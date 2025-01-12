using Avro;
using Avro.Specific;

namespace KafkaProduceSchemaReg.Data
{
    public class Order : ISpecificRecord
    {
        public long OrderId { get; set; }

        public string? Product { get; set; }

        public OrderSide Side { get; set; }

        public double Size { get; set; }

        public double Price { get; set; }

        public string? EntryDate { get; set; }

        public Schema Schema => Schema.Parse("{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"OrderId\",\"type\":\"long\"},{\"name\":\"Product\",\"type\":\"string\"},{\"name\":\"Side\",\"type\":{\"type\":\"enum\",\"name\":\"OrderSide\",\"symbols\":[\"Ask\",\"Bid\"]}},{\"name\":\"Size\",\"type\":\"double\"},{\"name\":\"Price\",\"type\":\"double\"},{\"name\":\"EntryDate\",\"type\":\"string\"}]}");

        public object? Get(int fieldPos)
        {
            switch (fieldPos)
        {
            case 0: return OrderId;
            case 1: return Product;
            case 2: return Side;
            case 3: return Size;
            case 4: return Price;
            case 5: return EntryDate;
            default: throw new AvroRuntimeException($"Bad index {fieldPos} in Get()");
        }
        }

        public void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: OrderId = (long)fieldValue; break;
                case 1: Product = (string)fieldValue; break;
                case 2: Side = (OrderSide)fieldValue; break;
                case 3: Size = (double)fieldValue; break;
                case 4: Price = (double)fieldValue; break;
                case 5: EntryDate = (string)fieldValue; break;
                default: throw new AvroRuntimeException($"Bad index {fieldPos} in Put()");
            }
        }
    }
}