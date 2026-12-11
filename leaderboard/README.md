# Leaderboard

React page for the submissions API: contestants upload an exchange, follow its
status, and see the standings.

```bash
cd leaderboard
npm install
VITE_API_URL=http://localhost:8000 npm run dev
```

It polls `GET /api/v1/leaderboard` every 5 seconds. After an upload to
`POST /api/v1/submissions` it polls `GET /api/v1/submissions/<id>` every
2 seconds until the submission is scored or has failed, and remembers the
id in the browser so a reload keeps following it.
