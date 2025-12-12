QSP Stage131 – Multistream × Re-key Completion

## Overview
Stage131 completes the core reliability and security features of the QSP (Quantum Safe Protocol).

This stage integrates:
- Multi-stream delivery
- Automatic re-key (epoch-based key rotation)
- ACK-based reliable delivery
- Reorder-safe, stream-isolated message handling

All features are verified through:
- Normal client/server execution
- Benchmark tests
- Fuzz (robustness) testing

## Key Features

### 1. Multi-stream Delivery
- Multiple independent streams (stream_id)
- Each stream maintains its own sequence space
- Out-of-order frames across streams are safely handled

### 2. Automatic Re-key (Epoch-based)
- Session keys rotate automatically after a threshold
- Old and new epochs coexist safely during transition
- No data loss during re-key

### 3. Reliable Delivery (ACK)
- Every DATA frame is ACKed
- Missing frames trigger retransmission
- Works correctly across streams and epochs

### 4. Robust Error Handling
- Invalid frames are rejected
- Sessions are safely closed on protocol violations
- Server process remains stable under fuzz attacks

## Directory Structure

stage131/
├── api/
│ ├── qsp_client_async.py
│ └── qsp_server_async.py
├── qsp_core/
│ ├── cipher.py
│ ├── key_epoch.py
│ └── hkdf.py
├── diagnostics/
│ └── fuzz_tester.py
├── transport/
│ └── message_frame.py
├── run_server131.py
├── run_client131.py
├── run_bench131_text.py
├── run_fuzz131.py
└── README.md

shell
コードをコピーする

## How to Run

### 1. Start Server
```bash
python3 run_server131.py
2. Run Client
bash
コードをコピーする
python3 run_client131.py
3. Benchmark Test
bash
コードをコピーする
python3 run_bench131_text.py
4. Fuzz Test
bash
コードをコピーする
python3 run_fuzz131.py
Test Results (Summary)
Test Type	Result
Client / Server	PASS
Multi-stream delivery	PASS
Re-key rotation	PASS
Benchmark	PASS
Fuzz robustness	PASS

Status
Stage131 marks a protocol-complete milestone:

Reliable

Secure

Attack-resistant

Extensible toward PQC × QKD integration

License
MIT License

Copyright (c) 2025 Motohiro Suzuki

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction...