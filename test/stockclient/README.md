# Stock client test

Holds a multi-turn conversation with the session API through an unmodified
`@ag-ui/client` `HttpAgent`, and checks after every turn that the client's
message list is the history the server expects.

```sh
npm ci
BASE_URL=http://localhost:8080 TOKEN=dev-token npm test
```

The backend's default profile must be a scripted agent, as with
`TARS_MODE=sessions` and no cluster. `make stock-client` starts one and runs
the test.
