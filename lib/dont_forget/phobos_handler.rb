require "avro_turf/messaging"
require "logger"
require "phobos"
require_relative "emailer_client"
require_relative "suggestion_email"

module DontForget
  # Reads suggestions from the topic with Phobos, and emails each one to the Emailer. Each message is Avro, with its
  # schema in the Confluent Schema Registry. Phobos calls consume for each message, and the topic and brokers come from
  # the listener and the environment, so the same class runs in production and in the service tests.
  class PhobosHandler
    include Phobos::Handler

    SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze

    def consume(payload, _metadata)
      suggestion = messaging.decode(payload)
      EmailerClient.new(ENV.fetch("EMAILER_BASE_URL")).send_email(SuggestionEmail.for(suggestion))
    end

    private

    def messaging
      @messaging ||= AvroTurf::Messaging.new(registry_url: ENV.fetch("SCHEMA_REGISTRY_URL"), schemas_path: SCHEMAS_PATH,
                                             logger: Logger.new(nil))
    end
  end
end
