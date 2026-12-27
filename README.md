# Dexploit docs

The source of [docs.dexploit.dev](https://docs.dexploit.dev), built with [Mintlify](https://mintlify.com).

## Preview

You need Node.js 20 or later.

```bash
npx --yes mint@4.3.125 dev
```

Open `http://localhost:3000`.

## Check your changes

```bash
npx --yes mint@4.3.125 validate
npx --yes mint@4.3.125 broken-links
bash scripts/build-llms-full.sh > llms-full.txt
```

The REST reference comes from `api-reference/openapi.json` and the WebSocket reference from `api-reference/asyncapi.json`.
