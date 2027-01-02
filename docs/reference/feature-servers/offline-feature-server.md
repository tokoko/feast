# Offline feature server

## Description

The Offline feature server is an Apache Arrow Flight Server that uses the gRPC communication protocol to exchange data.
This server wraps calls to existing offline store implementations and exposes interfaces as Arrow Flight endpoints.

## How to configure the server

## CLI

There is a CLI command that starts the Offline feature server: `feast serve_offline`. By default, remote offline server uses port 8815, the port can be overridden with a `--port` flag.

### Arrow over HTTP (experimental)

`feast serve_offline --transport http` serves the same operations as HTTP endpoints instead of Arrow Flight, for example `POST /offline/get_historical_features`. The OpenAPI documentation is available at `/docs`, and `/health` can be used as a liveness check.

* Results are returned as Arrow IPC streams (`application/vnd.apache.arrow.stream`).
* Requests without a table have a JSON body.
* Requests with a table, such as an entity dataframe, have an Arrow IPC stream as their body. The JSON encoded parameters are in the `feast.parameters` key of its schema metadata.

The permissions are the same for both transports. The Feast Operator only deploys the Arrow Flight server.

## Deploying as a service on Kubernetes

See [this](../../how-to-guides/running-feast-in-production.md#id-4.2.-deploy-feast-feature-servers-on-kubernetes) for an example on how to run Feast on Kubernetes using the Operator.

The Offline feature server can be deployed with a slight modification of the FeatureStore CR -
```yaml
apiVersion: feast.dev/v1
kind: FeatureStore
metadata:
  name: sample-offline-server
spec:
  feastProject: my_project
  services:
    offlineStore:
      server: {}
```
> _More advanced FeatureStore CR examples can be found in the feast-operator [samples directory](../../../infra/feast-operator/config/samples)._

## Server Example

The complete example can be found under [remote-offline-store-example](../../../examples/remote-offline-store)

## How to configure the client

Please see the detail how to configure offline store client [remote-offline-store.md](../offline-stores/remote-offline-store.md)

## Functionality Matrix

The set of functionalities supported by remote offline stores is the same as those supported by offline stores with the SDK, which are described in detail [here](../offline-stores/overview.md#functionality).

# Offline Feature Server Permissions and Access Control

## API Endpoints and Permissions

| Endpoint                              | Resource Type    | Permission    | Description                                       |
| ------------------------------------- |------------------|---------------|---------------------------------------------------|
| offline_write_batch                   | FeatureView      | Write Offline | Write a batch of data to the offline store        |
| write_logged_features                 | FeatureService   | Write Offline | Write logged features to the offline store        |
| persist                               | DataSource       | Write Offline | Persist the result of a read in the offline store |
| get_historical_features               | FeatureView      | Read Offline  | Retrieve historical features                      |
| pull_all_from_table_or_query          | DataSource       | Read Offline  | Pull all data from a table or read it             |
| pull_latest_from_table_or_query       | DataSource       | Read Offline  | Pull the latest data from a table or read it      |


## How to configure Authentication and Authorization ?

Please refer the [page](./../../../docs/getting-started/concepts/permission.md) for more details on how to configure authentication and authorization.