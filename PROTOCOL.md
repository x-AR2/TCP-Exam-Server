# Exam Protocol (version 1)

The service runs over TCP. TCP is a byte stream with no message boundaries, so every
message is wrapped in a frame.

## Framing (F2)

```
+----------------------+-------------------------------+
| 4 bytes: length N    | N bytes: UTF-8 JSON object    |
| big-endian, unsigned |                               |
+----------------------+-------------------------------+
```

* The receiver reads exactly 4 bytes, then exactly N bytes. A `recv()` may return fewer
  bytes than asked, so the code loops until it has all of them (partial reads).
* The sender uses `sendall()` (blocking) or `write()+drain()` (asyncio), which loop until
  all bytes are written (partial writes).
* Server-side limit on a request frame: 64 KiB. Absolute limit on any frame: 8 MiB.
  A larger length field closes the connection (protection against memory abuse).
* Timeouts: the first byte of a frame must arrive within the idle timeout. After the
  first byte arrives, the whole frame must complete within `frame_timeout` (default 10 s).
  This stops "slowloris" clients that send one byte every few seconds.

## Requests (client to server)

Every request is a JSON object with a `"type"`. Optional `"bye": true` asks the server to
close the connection after replying (the server then closes first, so the TIME_WAIT
state stays on the server).

| type | fields | meaning |
|------|--------|---------|
| LOGIN | `student_id` | Start (or re-enter) a session. Returns a token. |
| GET_PAPER | none | Download the question paper. |
| SAVE | `seq` (int >= 1), `qid` (int >= 0), `answer` (string <= 4096 chars) | Store one answer. |
| HEARTBEAT | none | "I am alive". Returns remaining time. |
| SUBMIT | `seq` (int >= 1) | Final submission. |
| RESUME | `token` | Re-attach to an existing session on a new connection. |

`seq` is a counter kept by the client for the whole session. Each new SAVE or SUBMIT
uses a larger seq. A retry after a lost ACK re-sends the same seq.

## Replies (server to client)

Success:

```json
{"type":"ACK","req":"SAVE","ok":true,"seq":7,"remaining":1234.567,"dup":false}
```

* `req`: which request this answers. `remaining`: seconds left, from the server clock
  (the server clock is the only authoritative clock).
* `dup`: true when the server already held this seq (a retry). Nothing was written twice.
* LOGIN and RESUME also carry `token`, `saved_seqs` (every seq the server holds),
  `last_seq`, and `submitted`.
* GET_PAPER also carries `paper`.

Error:

```json
{"type":"ERR","req":"SAVE","code":"EXAM_CLOSED","msg":"...","remaining":0.0}
```

Codes: `BAD_REQUEST`, `BAD_TYPE`, `NOT_LOGGED_IN`, `BAD_TOKEN`, `RATE_LIMITED`,
`EXAM_CLOSED`, `ALREADY_SUBMITTED`, `STORE_ERROR`.

Overload (the client must wait and retry with exponential backoff and jitter):

```json
{"type":"BUSY","req":"GET_PAPER","retry_after_ms":1000,"reason":"server_full"}
```

## Durability and idempotency rules (F4, F5)

1. A SAVE/SUBMIT/LOGIN ACK is sent only after the record is committed to SQLite (WAL
   mode, `synchronous=FULL` by default) by the single writer thread.
2. The pair (student_id, seq) is the primary key of the saves table. A repeated SAVE is
   ignored by the database (`INSERT OR IGNORE`) and answered with `dup: true`.
3. A SUBMIT is recorded once. After it commits, later SAVEs with a new seq are rejected
   with `ALREADY_SUBMITTED` (checked inside the writer, so it is race free).
4. If a SAVE for a given question arrives with a lower seq than one already stored for
   that question, both rows are kept and the higher seq is the current answer.

## Session and resume (F3)

* LOGIN creates a session (student_id -> token) and stores it durably.
* After a disconnect (or a server crash and restart), the client opens a new connection
  and sends RESUME with its token. The reply lists `saved_seqs`. The client re-sends any
  seq it was waiting for that is not in the list.
* A new connection for a session replaces the old one. The server closes the old
  connection (this clears half-open connections quickly).

## Typical exchange

```
C: LOGIN {student_id:"S00001"}        S: ACK {token, remaining, saved_seqs:[]}
C: GET_PAPER                          S: ACK {paper:{...}}
C: SAVE {seq:1, qid:3, answer:"B"}    S: ACK {seq:1, dup:false}
C: HEARTBEAT                          S: ACK {remaining}
   --- connection drops, ACK for seq 2 lost ---
C: RESUME {token}                     S: ACK {saved_seqs:[1,2]}   (seq 2 was stored)
C: SUBMIT {seq:3}                     S: ACK {dup:false}
```
