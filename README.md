# deployagram-java8-bookoverflow-junit4-proxy-demo

BookOverflow, on Java 8, tested with JUnit 4, WireMock and Kafka with Avro. The HTTP calls go through the Deployagram HTTP
Proxy, and the Kafka suggestions are reported to the Deployagram Collector by a producer interceptor.

BookOverflow suggests a book for a reader. `GET /BookOverflow/suggestion?email=...` calls ClassicBooks over HTTP for a
random book, publishes the suggestion to `SuppliedSuggestionsTopic` as an Avro `DontForgetMessage`, and returns the book.
The message is the same one the Quarkus Avro demo publishes.

## What it is for

* test a Java 8 service that calls another HTTP service and publishes to Kafka, with the Deployagram HTTP Proxy recording
  both sides of each HTTP call;
* run the tests on Java 8, which none of the other Java demos do;
* write the tests in **JUnit 4**, with the `DeployagramRule`.

## Tech

* Java 8, Maven (no wrapper: use `mvn`)
* JDK `HttpServer` for the application, Kafka with Avro through Testcontainers
* JUnit 4, WireMock, Awaitility
* Deployagram: `deployagram-junit4` (`DeployagramRule`), `deployagram-environment`, `deployagram-kafka-interceptors`

## Project layout

```
src/main/avro/dont_forget_message.avsc                   the message schema; the Avro plugin generates the Java classes
src/main/java/com/deployagram/demo/bookoverflow/
    BookOverflowServer.java          the application; it takes its Kafka producer as a constructor argument
src/test/java/com/deployagram/demo/bookoverflow/
    BookOverflowServiceTest.java     the JUnit 4 tests; ClassicBooks is a WireMock stub on port 9050
    BookOverflowEndpoints.java       the ports, paths and topic the tests share
    KafkaSchemaRegistry.java         Kafka and the Schema Registry, in Testcontainers, on the deployagram network
    DeployagramStack.java            starts the Collector and the Proxy, posts the routes, and sets the producer interceptor
```

## Run the tests

You need Java 8, Maven, and Docker running, with the Deployagram images pulled.

Java 8 is chosen in one of two ways:

* **With SDKMAN:** run `sdk env` in this folder, which reads `.sdkmanrc` and selects Java 8 for the shell. If SDKMAN's auto-env is on, this happens when you enter the folder. Then `JAVA_HOME` is not needed.
* **Without SDKMAN:** set `JAVA_HOME` to a Java 8 JDK yourself.

Shells that don't load SDKMAN, such as IDE run configurations and CI, don't read `.sdkmanrc`. Set `JAVA_HOME` there.

Create two files in this folder. Both are listed in `.gitignore`. **Never commit them.**

`.env`

```
DEPLOYAGRAM_LICENSE_KEY=<your licence key>
DEPLOYAGRAM_CLOUD_USERNAME=<your Deployagram Cloud username>
DEPLOYAGRAM_CLOUD_PASSWORD=<your Deployagram Cloud password>
DEPLOYAGRAM_CLIENT_ID=<your Deployagram client ID>
```

`.deployagram` contains your licence file (the `-----BEGIN LICENSE FILE-----` block).

From the command line, the `set -a` line exports the variables in `.env` for the Maven run. Run it in a shell that has Java 8 selected, as above:

```bash
sdk env
set -a; source .env; set +a
mvn -B test
```

Without SDKMAN, set `JAVA_HOME` to a Java 8 JDK for the run:

```bash
set -a; source .env; set +a
JAVA_HOME=/path/to/jdk-8 mvn -B test
```

From IntelliJ IDEA, the run configuration does not read `.env`. Add the same variables to the run configuration's
environment variables, or use the EnvFile plugin pointed at `.env`. If `DEPLOYAGRAM_LICENSE_KEY` is missing, the proxy
starts with a placeholder licence key, stops immediately, and the test fails with
`The Deployagram HTTP Proxy is not running`.

The `@Deployagram` annotation starts the Collector and the HTTP Proxy in Docker, if they are not already running.

### What the tests check

* `suggestsTheBookFromClassicBooksAndPublishesIt` requests a suggestion for `test@deployagram.com`. It checks that BookOverflow
  returns the book from ClassicBooks, and that the suggestion is on `SuppliedSuggestionsTopic`, read back from Kafka.
* `rejectsARequestWithoutAnEmailAddress` requests a suggestion with no email, and expects `400 Bad Request`.

## Deployagram instrumentation

* **Proxy.** BookOverflow calls ClassicBooks through the Proxy on port 9080, and the Proxy forwards to WireMock. The test
  also calls BookOverflow through the Proxy, so both sides of each HTTP call are recorded under the test's name.
* **Kafka.** `SchemaAwareProducerInterceptor` reports each acknowledged suggestion to the Collector. The Collector reads the
  record back from the broker and decodes it with the registry, so `KafkaSchemaRegistry` registers both with the Collector
  by their Docker names.
* **Collector.** The Collector is found or started by `DeployagramEnvironment`. Only the containers this run started are
  stopped at the end. A Collector that was already running is reused.

## Pipeline

`.github/workflows/prod-release.yml` runs the tests on Java 8, then checks the contract before a Prod release. It needs the
repository secrets listed at the top of the workflow.

## [License](./LICENSE)
