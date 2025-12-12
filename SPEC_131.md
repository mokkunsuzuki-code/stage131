Stage131 SPEC — Multi-Stream × Re-key 完全化（QSP-131）
MIT License © 2025 Motohiro Suzuki

---

## 0. 目的（この段階で達成すること）
Stage131 では **「マルチストリーム」と「鍵更新（re-key）」を同時に成立**させ、長時間・多ストリーム通信でも破綻しない “QUICっぽい実用形” に近づける。

具体的に：

- **複数 stream_id を同時に流しても**（並行送信）、
  - ACK/NACK と再送が stream ごとに破綻しない
  - out-of-order（Stage128）でも in-order deliver が stream ごとに成立
- **re-key（Stage130）中でも**
  - ACK/NACK/再送が壊れない（epoch跨ぎの整合が取れる）
  - 旧epochの再送・遅延パケットも安全に処理できる（許容/拒否のルールが明確）

---

## 1. 対象範囲（Scope）
### 1.1 対象
- TCP上での QSP フレーム（transport/message_frame.py）
- api の client/server async 実装（api/qsp_client_async.py, api/qsp_server_async.py）
- 信頼性（ACK/NACK, retransmit）と順序制御（ReorderBuffer）
- 鍵更新（epoch管理、re-keyフレーム、適用タイミング）

### 1.2 非対象（この段階ではやらない）
- 輻輳制御（Stage129）本格版
- ファイル分割送信の完全最適化（別段階）
- PQC/QKD フォールバック（Stage132以降）

---

## 2. 用語
- **stream_id**: 論理チャネル。各ストリームは独立に順序・ACK対象。
- **seq**: 各 stream_id 内の連番（0,1,2,...）
- **epoch**: 鍵世代（1,2,3,...）。re-keyで更新される暗号鍵の世代。
- **in_flight**: 送信済みでACK未受領のフレーム集合。
- **ReorderBuffer**: out-of-order を並び替え、in-order deliver を実現するバッファ。

---

## 3. 仕様（プロトコル要件）

## 3.1 フレーム種別（Frame Types）
既存（Stage127/128/130）に加え、re-key 完全化のために以下を明確化する：

- `HANDSHAKE`
- `TEXT`
- `ACK` / `NACK`
- `REKEY`（鍵更新要求/通知）
- `ERROR`（継続利用：異常通知）
- `CLOSE`（継続利用：正常終了理由）

※ 名前は実装都合で変えてよいが、意味は固定。

---

## 3.2 ヘッダ必須項目
全ての信頼性対象フレーム（TEXT/ACK/NACK/REKEY/ERROR/CLOSE）は以下を持つ：

- `sid`（stream_id）
- `seq`（stream内連番）
- `epoch`（鍵世代）
- `flags`（ACK要求、再送など）
- `session_id`（ハンドシェイク確立後のセッション識別）

### 重要ルール
- **seqはstreamごとに独立**
- **epochはセッション全体で共通**（同一セッション内で全ストリーム同じ世代）
- ACK/NACK は **(sid, seq, epoch)** を参照して送信状態を解決する

---

## 3.3 送信側（Client/Server共通）— 信頼性管理
送信側は以下を保持する：

- `next_seq[sid]`: 次に使う seq
- `in_flight[(sid, seq)] = OutboundRecord(...)`
  - 送信時 epoch
  - 暗号化済みペイロード
  - 送信時刻、retry回数

### 再送条件
- `ack_timeout_sec` 経過で再送（最大 `max_retry`）
- NACK受領時は即再送（ただし max_retry を超えない）

### 再送時の epoch ルール（Stage131の核）
**in_flight のレコードは「送信時 epoch」で固定**する。

- ACK/NACK は「該当する送信時 epoch」を含めて照合する
- 再送も原則 **同じ epoch で暗号化した ciphertext を再送**する  
  （＝epoch跨ぎで ciphertext を作り直して送らない）

> これにより re-key 中でも “過去に送ったもの” の整合が崩れない。

---

## 3.4 受信側 — in-order deliver（streamごと）
受信側は stream_id ごとに ReorderBuffer を持つ：

- `reorder[sid]`:
  - `expected_seq`
  - `buffer{seq: plaintext}`

受信した TEXT は以下で処理：

1) epoch が受理可能か判定（3.5）
2) 复号（decrypt）
3) `reorder[sid].push(seq, plaintext)`
4) `pop_ready()` で `expected_seq` から連続する分だけ deliver

---

## 3.5 epoch 受理ルール（re-key 中の安全性）
受信側は `current_epoch` を持つ。

許容する epoch は以下：

- `epoch == current_epoch` : 通常処理
- `epoch == current_epoch - 1` : **猶予期間として許容（任意）**
  - re-key 直後に遅延した旧epochパケットを救済するため
  - ただし `old_epoch_grace_packets` もしくは `old_epoch_grace_sec` の上限を設ける
- それ以外：
  - `epoch < current_epoch - 1` → 古すぎる：拒否
  - `epoch > current_epoch` → 未来：拒否（REKEY未同期扱い）

拒否時は `ERROR` 送信またはログのみ（実装方針で選択）

---

## 3.6 REKEY フロー（完全化）
### 3.6.1 トリガ
- `rekey_after_n`（送信TEXTが n 件ごと）
- または `rekey_after_sec`（一定時間）

### 3.6.2 手順（最小安全版）
1) 送信側が `REKEY(epoch=current_epoch, next_epoch=current_epoch+1)` を送る
2) 受信側が検証・適用準備
3) 受信側は `ACK(REKEY)` を返す（または REKEY-ACK 専用でも可）
4) 双方が `current_epoch += 1` を適用
5) 以降の TEXT は新epochで暗号化
6) 旧epochは猶予ルールに従い短期許容

※ 送信側が REKEY のACKを受け取れない場合、タイムアウト再送を行う。

---

## 3.7 マルチストリームの “公平性（簡易）”
Stage131 は輻輳制御（Stage129）ではないが、暴走を避けるための最低限を入れる：

- `max_in_flight_per_stream`
- `max_in_flight_total`

これで「ある1ストリームが無限に占有」を防ぐ。

---

## 3.8 診断・テスト要件
### 3.8.1 run_client131.py
- sid=1 と sid=2 を交互/同時に送る
- re-key を途中で必ず発生させる（例：after 5 messages）
- 成功条件：
  - サーバで両sidのメッセージが順序どおり deliver
  - epochが途中で 1→2 に切り替わっても破綻しない
  - ACK/NACK 再送ログが出ても最終的に収束

### 3.8.2 run_bench131_text.py
- 2～4ストリーム並列で round を回す
- `rekey_after_n` を小さめにして頻繁に鍵更新させる
- 成功条件：
  - 最後まで落ちない
  - total time / throughput を表示

### 3.8.3 run_fuzz131.py
- Stage126/127/130 の fuzz_tester を流用
- 成功条件：
  - サーバがクラッシュしない（例外は握りつぶさずログ化→セッションclose）
  - Unknown frame / bad header / bad len で落ちない

---

## 4. 実装ファイル構成（推奨）
stage131/
api/
qsp_client_async.py
qsp_server_async.py
qsp_core/
key_epoch.py # epoch管理、re-key導出
hkdf.py # HKDF（なければ実装）
reliability.py # (sid,seq) in_flight / ack / retransmit
reorder_buffer.py # streamごとのin-order deliver
transport/
message_frame.py
diagnostics/
fuzz_tester.py
run_server131.py
run_client131.py
run_bench131_text.py
run_fuzz131.py
README.md
LICENSE
SPEC_131.md

yaml
コードをコピーする

---

## 5. 完了条件（Definition of Done）
- クライアント/サーバが正常に起動し、TEXTが複数 stream で送受信できる
- out-of-order を混ぜても streamごとに in-order deliver される
- re-key が途中で発生しても ACK/NACK/再送が破綻しない
- bench が完走する
- fuzz でクラッシュしない
- README と LICENSE（MIT）が揃っている

---

## 6. License
MIT License  
Copyright (c) 2025 Motohiro Suzuki