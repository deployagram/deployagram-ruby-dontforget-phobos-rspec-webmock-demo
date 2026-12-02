require "avro_turf/messaging"
require "fileutils"
require "kafka"
require "logger"
require "webmock"
require "deployagram/phobos"
require "deployagram/webmock"
require_relative "../../lib/dont_forget/phobos_handler"

# The Kafka stack, the Emailer stub, and the Phobos listener for the Don't Forget tests. The stack starts once per
# suite. The listener runs on a thread, and each example stops it before the example ends.
module SuggestionSupport
  EMAILER_URL = "http://emailer:8080".freeze
  EMAILER_PATH = "/Emailer/email".freeze
  SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze
  GROUP_ID = "dont-forget-phobos".freeze
  LOG_DIR = File.expand_path("../../log", __dir__).freeze

  class << self
    attr_reader :stack, :emails, :topic

    def start
      WebMock.enable!
      WebMock.disable_net_connect!(allow_localhost: true)
      logger = Deployagram::RSpec.suite.environment.logger_client
      @stack = Deployagram::Kafka::Stack.start_for(logger)
      @topic = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"
      @kafka = Kafka.new(seed_brokers: [@stack.bootstrap_servers], client_id: "suggestion-writer", logger: Logger.new(nil))
      @kafka.create_topic(@topic, num_partitions: 1, replication_factor: 1)
      ENV["EMAILER_BASE_URL"] = EMAILER_URL
      ENV["SCHEMA_REGISTRY_URL"] = @stack.schema_registry_url

      FileUtils.mkdir_p(LOG_DIR)
      Phobos.configure("logger" => { "file" => File.join(LOG_DIR, "phobos.log"), "level" => "warn" },
                       "kafka" => { "client_id" => "dont-forget-phobos-tests", "seed_brokers" => [@stack.bootstrap_servers] },
                       "consumer" => {})
      # The handler reports each record before it consumes it, through the Collector recorder prepended to the handler.
      DontForget::PhobosHandler.prepend(Deployagram::Phobos.recorder(logger, consuming_app: "DontForget"))
      Deployagram::WebMock.record(logger, caller: "DontForget", callees: { "emailer:8080" => "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer" })
    end

    def stop
      stop_consumer
    ensure
      @kafka&.close
      @stack&.stop
      @stack = nil
    end

    # Runs the Phobos listener on a thread. The Emailer is a WebMock stub, registered for each example. Each email it is
    # sent goes on a queue, for the example to check.
    def start_consumer
      @emails = Queue.new
      WebMock.stub_request(:post, "#{EMAILER_URL}#{EMAILER_PATH}").to_return do |request|
        @emails << JSON.parse(request.body)
        { status: 204 }
      end

      @listener = Phobos::Listener.new(handler: DontForget::PhobosHandler, group_id: GROUP_ID, topic: @topic)
      @consumer_thread = Thread.new { @listener.start }
    end

    # Stops the listener, as a deployment does, and waits for it to finish the message it is on.
    def stop_consumer
      return unless @listener

      @listener.stop
      @consumer_thread&.join(30)
      @listener = nil
      @consumer_thread = nil
    end

    # Writes a suggestion to the topic, encoded with its Avro schema.
    def publish_suggestion(message)
      encoder = AvroTurf::Messaging.new(registry_url: @stack.schema_registry_url, schemas_path: SCHEMAS_PATH,
                                        logger: Logger.new(nil))
      value = encoder.encode(message, schema_name: "DontForgetMessage", namespace: "com.deployagram.demo.quarkus.avro",
                             subject: "#{@topic}-value")
      @kafka.deliver_message(value, topic: @topic)
    end
  end
end
