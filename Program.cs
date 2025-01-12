using Confluent.Kafka;
using KafkaProduceSchemaReg;
using KafkaProduceSchemaReg.Config;
using KafkaProduceSchemaReg.Data;
using KafkaProduceSchemaReg.Serdes;

// builder
var builder = Host.CreateApplicationBuilder(args);

// config options
builder.Services.AddOptions();
builder.Services.Configure<Kafka>(builder.Configuration.GetSection("Kafka"));

// serdes
// builder.Services.AddSingleton<ISerializer<Order>, JsonSerializer<Order>>();
builder.Services.AddSingleton<IAsyncSerializer<Order>, AvroSerializer<Order>>();

// hosted svc
builder.Services.AddHostedService<Worker>();

// host
var host = builder.Build();
host.Run();
