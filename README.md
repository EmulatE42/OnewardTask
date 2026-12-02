# Oneward take-home

Service between a chat platform, an AI agent and an HR system of record.
Design and decisions: [PLAN.md](PLAN.md), [DECISIONS.md](DECISIONS.md).

## Requirements
- Node 20+
- Docker (Postgres runs via docker-compose on host port **5433**)

## Commands
```bash
npm install
npm start          # Postgres (docker compose) + service on :3000, migrates on boot
npm run fakes      # Fake Chat :4001, Fake Agent :4002, Fake Records :4003 + scenarios
npm test           # all tests (uses the separate `oneward_test` database)
npm run typecheck
npm run db:down    # stop Postgres
```

## Configuration
See the env table in PLAN.md §7. Defaults work out of the box.
