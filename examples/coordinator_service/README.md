# The coordinator as a service

A coordinator that runs with `--serve` in one container, a sample executor in
another, and a Postgres table the executor writes its actions to. All on one host.

```bash
cd examples/coordinator_service/docker
docker compose up --build --detach
docker compose logs --follow executor
```

The executor goes through five refunds. For each it reads the limit from
`policy/refund-limit.txt`, begins the action's key at the coordinator, inserts the
row and settles the key from what the table then shows:

```
demo/refund-1: paid 40
demo/refund-2: paid 75
demo/refund-3: over the limit of 100, not paid
demo/refund-4: paid 15
demo/refund-5: paid 60
the table holds 4 refunds, 190 in total
```

**Run the executor again.** Every key was begun before, so it writes nothing:

```bash
docker compose run --rm executor
```

**Kill the coordinator while the executor works.** The container restarts, and the
executor waits, attaches again and goes on with the next refund. A refund it had not
begun is paid by the next run. One it had begun and not settled stays `unknown`, and
no run writes under that key again:

```bash
docker compose down --volumes
docker compose up --detach
docker compose exec coordinator python -c "import os; os.kill(int(open('/workspace/.coherence/server.pid').readline()), 9)"
docker compose logs --follow executor
```

**Remove everything,** the records and the table included:

```bash
docker compose down --volumes
```

## What to keep when you copy it

- **One user.** The coordinator and its clients run as uid `10001`. Only the user that
  starts the coordinator can be its client.
- **A network that outlives the coordinator.** It listens on `127.0.0.1` only, so the
  executor has to share its network. Both join the container `net`, which does
  nothing else. An executor that joined the coordinator's own network would lose it at
  the first restart.
- **The policy before the first start.** The coordinator reads
  `.coherence/tracked.yaml` and `strict_mode.yaml` once, when it starts, so the image
  brings both. The globs in `managed=` have to be in them, written the same way.
- **`restart: on-failure`.** A coordinator that was asked to stop exits `0` and stays
  stopped.
- **A named volume for the workspace.** `.coherence` is made `0700` at each start, and
  the store in it needs a local disk with file locks.

On a host with systemd use a unit instead: see
[Running the coordinator as a service](../../docs/guide.md#running-the-coordinator-as-a-service).
