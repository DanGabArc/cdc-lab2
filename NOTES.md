# Notes

Team: Daniil Gabrielyan, MCS-2502 (solo)

**How to run my image:**

After GitHub Actions publishes the image, run this in the fork on the same commit:

```sh
IMAGE=ghcr.io/dangabarc/cdc-lab2:$(git rev-parse HEAD) docker compose up
```

Check the first node at `http://localhost:8001/health`.

**One design decision and why:**

Each peer has its own queue and one sender thread. If node B is offline, node A
can still send to node C. Transfers and snapshot markers use the same queue,
so a marker cannot pass an earlier transfer.

**One bug I had, how I found it, and a link to the commit that fixed it:**

I tested `POST /transfer` with `{"to": "node-b"}` and no amount. The server
closed the connection because it tried to read a missing field. It now checks
both fields before changing the balance and returns HTTP 400 for a bad request.
[Fix](https://github.com/DanGabArc/cdc-lab2/commit/a249890b18b683ad206badb4b997d5ac8b4ec400)
