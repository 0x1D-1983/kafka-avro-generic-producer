using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using KafkaProduceSchemaReg.Config;
using KafkaProduceSchemaReg.Data;
using Microsoft.Extensions.Options;

namespace KafkaProduceSchemaReg;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly Kafka _config;

    public Worker(
        ILogger<Worker> logger,
        IOptionsMonitor<Kafka> config)
    {
        _logger = logger;
        _config = config.CurrentValue;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = _config.BootstrapServers,
            ClientId = "producer-janos",
            Partitioner = Partitioner.Murmur2Random
        };

        var schemaRegistryConfig = new SchemaRegistryConfig
        {
            Url = _config.SchemaRegistryUrl
        };

        using (var schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryConfig))
        {
            var schemaRaw = await schemaRegistry.GetLatestSchemaAsync(SubjectNameStrategy.Topic.ConstructValueSubjectName(_config.TopicName));
            _logger.LogInformation("The JSON schema corresponding to the written data: {0}", schemaRaw);

            using (var producer = new ProducerBuilder<Null, GenericRecord>(producerConfig).SetValueSerializer(new AvroSerializer<GenericRecord>(schemaRegistry)).Build())
            {
                Order order = new Order
                {
                    OrderId = 2,
                    Product = "AAPL",
                    Side = OrderSide.Ask,
                    Size = 100,
                    Price = 236.85,
                    EntryDate = new DateTime(2025, 1, 10, 9, 0, 0).ToString()
                };

                var orderSchema = (Avro.RecordSchema)Avro.Schema.Parse(File.ReadAllText("Order.V1.asvc"));
                var orderSideSchema = (Avro.EnumSchema)Avro.Schema.Parse(File.ReadAllText("OrderSide.V1.asvc"));

                var record = new GenericRecord(orderSchema);
                record.Add("OrderId", order.OrderId);
                record.Add("Product", order.Product);
                record.Add("Side", new GenericEnum(orderSideSchema, "Ask"));
                record.Add("Size", order.Size);
                record.Add("Price", order.Price);
                record.Add("EntryDate", order.EntryDate);

                try
                {
                    await producer.ProduceAsync(_config.TopicName, new Message<Null, GenericRecord> { Value = record });
                    _logger.LogInformation($"Message produced to Kafka");
                }
                catch (Exception e)
                {
                    _logger.LogError(e, "Error producing message");
                }
            }
        }
    }
}