# Don't Forget demo (Phobos, RSpec, WebMock)

A Phobos handler that reads suggestions from a Kafka topic and emails each one to the Emailer over HTTP. The Avro messages
carry their schema in the Confluent Schema Registry. The service tests run the Phobos listener on a thread, with the
Emailer stubbed by WebMock, and record each consumed record with `Deployagram::Phobos`, which is prepended to the handler.

## Run the tests

Docker must be running.

```bash
bundle install
bundle exec rspec
```

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
