# Notes

Team: Zhumakyz Kazakbay

**How to run my image:** the three nodes need each other's names, so start them with the given `compose.yml`
(replace `<SHA>` with the full SHA of the last commit on `main`):

```bash
IMAGE=ghcr.io/jumakyz/cdc-lab2:<SHA> docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8003/log
docker compose down
```

**One design decision and why:** each node has one FIFO queue and one background thread per peer, and everything goes
through it: chat messages, store writes, money and snapshot markers. Items are numbered. The sender removes an item only
after the peer confirmed it, and the receiver skips numbers it already processed. Retrying gives "nothing is lost",
skipping gives "nothing is doubled", so together every item is processed exactly once. The fixed order is also what the
Chandy-Lamport snapshot requires: money sent before a marker must arrive before it. The price is that one slow item
delays everything behind it, and that the queues are lost if a node restarts, because all data is in memory.

**One bug I had, how I found it, and a link to the commit that fixed it:** I tried to rewrite `vc_max` and `vc_covers` myself. I put fixed numbers (4, 3, 5) where the counters of each node should be read from the clocks, and compared whole dicts with `x<y`, which Python does not support. I found it in the Actions tab: 9 of 14 tests failed, for example `test_vector_clock` (messages did not reach node-a) and `test_store_conflict_and_merge` (PUT answered HTTP 400). I fixed it by going back to the version that reads each counter with `.get(n, 0)`: https://github.com/Jumakyz/cdc-lab2/commit/12558921b46b0ec6027d93d9b89450e567a81dd9
