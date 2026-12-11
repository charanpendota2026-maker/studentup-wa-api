# studentup-wa-api

A small HTTP service that sends WhatsApp messages to groups safely, in front of
[WAHA](https://waha.devlike.pro/) (WhatsApp HTTP API, NOWEB engine - the Baileys
engine, no browser).

WAHA owns the WhatsApp session. This service owns the part WAHA does not do:

- **one URL per group**: `POST /send/text` with a single exact group name,
- **pacing**: a 30-40 second random gap between groups, one item per group,
- **no duplicates**: a durable ledger means the same item never goes to the same
  group twice, even across restarts,
- **gated sends**: the group's recent messages are read first and the send is
  skipped if the item is already there,
- **resumable batches**: a job that is interrupted resumes where it stopped.

## How it fits together

```
your script -> POST /send/text (bearer token)
                    |
                    v
            studentup-wa-api  (this repo, Node 22)
              |  pacing queue, ledger, gate
              v
            WAHA (devlikeapro/waha, NOWEB engine)
              |  WhatsApp linked-device session
              v
            WhatsApp groups
```

WAHA stores the WhatsApp session in Postgres (`WHATSAPP_SESSIONS_POSTGRESQL_URL`),
so a restart, redeploy or cold start never needs the phone to pair again.

## Environment

| Variable | Purpose |
| --- | --- |
| `PORT` | set by the host |
| `API_TOKEN` | bearer token this API requires. Without it every authenticated route returns 503 |
| `WAHA_URL` | base URL of the WAHA service, e.g. `https://studentup-wa.onrender.com` |
| `WAHA_API_KEY` | WAHA's `X-Api-Key` |
| `WAHA_SESSION` | session name, default `default` |
| `DATABASE_URL` | Postgres for the ledger and jobs (Neon free tier is fine) |
| `MIN_GAP_MS` / `MAX_GAP_MS` | pacing window, defaults 30000 / 40000 |
| `GATE_LOOKBACK` | how many recent messages to read before a send, default 30 |

## Run it

```bash
npm install
API_TOKEN=... WAHA_URL=https://... WAHA_API_KEY=... DATABASE_URL=... npm start
```

## Endpoints

All routes except `/health` and `/pair` need `Authorization: Bearer $API_TOKEN`.

```
GET  /health                      service + WhatsApp session state
GET  /groups?q=                   live group list with exact names and ids
GET  /groups/:name/recent         what the group shows right now
POST /send/text                   { "groups": ["Exact Group Name"], "text": "..." }
POST /send/link                   { "groups": [...], "url": "...", "text": "..." }
POST /send/document               { "groups": [...], "url": "...", "fileName": "...", "mimetype": "...", "caption": "..." }
POST /send/poll                   { "groups": [...], "question": "...", "options": ["A","B"], "selectableCount": 1 }
GET  /jobs/:id                    per-group result of a batch
POST /pair/code                   { "phone": "9182739312" } -> 8-character pairing code
GET  /pair?pin=NNNNNN             pairing page with the QR code
```

`groups` accepts one name or a list. Names must match exactly (case and extra
spaces are ignored); a name that does not match is refused with suggestions and
nothing is sent. Add `"dryRun": true` to resolve and record targets without
sending.

Example:

```bash
curl -s -X POST "$API/send/text" \
  -H "Authorization: Bearer $API_TOKEN" -H 'Content-Type: application/json' \
  -d '{"groups":["AP Mega DSC"],"text":"AP DSC hall tickets are out"}'
```

```json
{ "jobId": "…", "status": "queued", "groups": ["AP Mega DSC"], "gapSeconds": [30,40], "checkUrl": "/jobs/…" }
```

## Pairing (once per phone)

1. `POST /pair/code` with the full international number, digits only.
2. On that phone: WhatsApp > Settings > Linked devices > Link a device >
   **Link with phone number instead**, then type the 8-character code.
   (Or open `/pair?pin=…` on a screen and scan the QR.)
3. `GET /health` shows `whatsapp.status: WORKING` when the link is live.

## First-run test plan

1. `GET /groups?q=Telangana` and pick two real group names.
2. `POST /send/text` with `dryRun: true` to confirm resolution.
3. `POST /send/text` to **one** group. Check it arrives.
4. Repeat the same call: it must return `skipped / already-sent-to-this-group`.
5. `POST /send/text` to **two** groups and watch `GET /jobs/:id`: the second send
   lands 30-40 seconds after the first.
6. Send a document by URL, then a poll.

## Limits worth knowing

- **Ban risk.** Unofficial WhatsApp clients like this one are against WhatsApp's
  terms and a number can be limited or banned. Nothing removes that risk; pacing,
  one item per group, the ledger and the gate only keep it low. Stop on any
  WhatsApp warning.
- The free host sleeps after 15 minutes without traffic and wakes in about a
  minute; the session survives because it lives in Postgres.
- A sleeping service cannot receive messages until it wakes.
