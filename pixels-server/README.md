# Pixels Server

`pixels-server` provides the REST and RPC APIs for external clients and modules to access the services in Pixels.
All the internal components in Pixels are deployed in an isolated network for security, and only the authorized 
and authenticated services are exposed to the external users.

## Usage

After building Pixels with maven, find `pixels-server-*.jar` in `pixels-server/target`.
Run it using the command:
```bash
java -jar pixels-server-*.jar
```
The default REST service port is 18891, and the default RPC service port is 18892.
A simple web UI is also provided on http://localhost:18891.

Optionally, you can use an external configuration file (i.e., `application.properties`) like this:
```bash
java -jar --spring.config.location=file:///[path-to-application.properties] pixels-server-*.jar
```
In the external `application.properties`, you can customize the configuration properties such  
as the server addresses and ports.

## Query engines

The existing REST endpoint `POST /api/query/submit-query` accepts an optional
`engine` (`trino` or `native`). The default is Trino. Native requires `schema`.
Use a positive `limitRows` to retrieve rows. The submitted and completed responses
include the selected engine. A failed query is never retried on another engine.

See the [routing guide](../docs/native-query/2026-12-17-server-routing.md)
for configuration, local startup, request examples and tests.

## Worker coordination

Set `worker.coordinate.server.owner=pixels-server` in the shared pixels.properties
and deploy the matching pixels-trino connector before starting the host. Worker RPC
uses its own port (18894 by default). Use `trino` for legacy Trino stream plans.
See the [coordination guide](../docs/native-query/2026-12-17-query-coordinator.md)
for ownership, shutdown, compatibility and verification.
