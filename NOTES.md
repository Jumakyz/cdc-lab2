# Notes

Team: TODO your name (and partner name)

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

**One bug I had, how I found it, and a link to the commit that fixed it:** TODO
