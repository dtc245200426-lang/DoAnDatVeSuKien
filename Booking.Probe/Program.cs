
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

// ============================================
// BÀI 7.2 - RABBITMQ EVENT-DRIVEN PUB/SUB
// Đề tài 03: Hệ thống đặt vé sự kiện phân tán
// ============================================

// Kết nối RabbitMQ
var factory = new ConnectionFactory
{
    HostName = "localhost"
};

await using var connection =
    await factory.CreateConnectionAsync();

await using var channel =
    await connection.CreateChannelAsync();

// Khai báo Topic Exchange
await channel.ExchangeDeclareAsync(
    exchange: Topics.Exchange,
    type: ExchangeType.Topic,
    durable: true,
    autoDelete: false);

Console.WriteLine("====================================");
Console.WriteLine("BAI 7.2 - RABBITMQ PUB/SUB");
Console.WriteLine($"Exchange: {Topics.Exchange}");
Console.WriteLine("====================================");

// ============================================
// PHẦN 1: EVENT PUBLISHER
// ============================================

if (args.Length >= 3 && args[0] == "send")
{
    var key = args[1];

    // Kiểm tra Routing Key
    if (!key.StartsWith("order.") &&
        !key.StartsWith("user.") &&
        key != "order")
    {
        Console.WriteLine(
            "Chi su dung routing key order hoac user.");

        return;
    }

    // Quản lý phiên bản sự kiện
    // Mặc định sử dụng Version 1
    var version = 1;

    if (args.Length > 4)
    {
        if (!int.TryParse(args[4], out version) ||
            (version != 1 && version != 2))
        {
            Console.WriteLine(
                "Version khong hop le. Chi chap nhan 1 hoac 2.");

            return;
        }
    }

    // Tạo sự kiện thử nghiệm
    var sample = new
    {
        EventId = args[2],
        Version = version,
        Message = args.ElementAtOrDefault(3) ?? "Dat ve",
        OccurredAt = DateTimeOffset.UtcNow
    };

    var body =
        JsonSerializer.SerializeToUtf8Bytes(sample);

    var properties = new BasicProperties
    {
        ContentType = "application/json",
        MessageId = sample.EventId,
        Persistent = true
    };

    // Phát sự kiện tới Topic Exchange
    await channel.BasicPublishAsync(
        exchange: Topics.Exchange,
        routingKey: key,
        mandatory: false,
        basicProperties: properties,
        body: body);

    Console.WriteLine("[PUBLISHER]");
    Console.WriteLine($"Routing Key: {key}");
    Console.WriteLine($"EventId: {sample.EventId}");
    Console.WriteLine($"Version: {sample.Version}");
    Console.WriteLine($"Message: {sample.Message}");
    Console.WriteLine($"OccurredAt: {sample.OccurredAt:O}");
    Console.WriteLine("Da phat su kien.");

    return;
}

// ============================================
// PHẦN 2: EVENT SUBSCRIBER
// ============================================

// Nhận Binding Pattern từ tham số dòng lệnh
var pattern = args.FirstOrDefault() ?? "order.*";

// Tạo Queue riêng cho từng Subscriber
var queue = await channel.QueueDeclareAsync(
    queue: "",
    durable: false,
    exclusive: true,
    autoDelete: true);

// Liên kết Queue với Topic Exchange
await channel.QueueBindAsync(
    queue: queue.QueueName,
    exchange: Topics.Exchange,
    routingKey: pattern);

// Lưu danh sách EventId đã xử lý
var processedIds = new HashSet<string>();

var consumer = new AsyncEventingBasicConsumer(channel);

consumer.ReceivedAsync += async (_, eventArgs) =>
{
    try
    {
        // Đọc dữ liệu JSON
        using var document =
            JsonDocument.Parse(eventArgs.Body);

        var root = document.RootElement;

        // Đọc mã định danh sự kiện
        var eventId =
            root.TryGetProperty("MessageId", out var messageId)
                ? messageId.GetString()
                : root.GetProperty("EventId").GetString();

        if (string.IsNullOrWhiteSpace(eventId))
        {
            throw new JsonException("EventId khong hop le");
        }

        // Đọc phiên bản sự kiện
        var eventVersion =
            root.TryGetProperty("Version", out var versionValue)
                ? versionValue.ToString()
                : "Khong xac dinh";

        // Idempotency: kiểm tra sự kiện trùng lặp
        if (!processedIds.Add(eventId))
        {
            Console.WriteLine(
                $"[DUPLICATE] Bo qua su kien trung: {eventId}");

            await channel.BasicAckAsync(
                eventArgs.DeliveryTag,
                multiple: false);

            return;
        }

        Console.WriteLine();
        Console.WriteLine("------------------------------------");
        Console.WriteLine("[SUBSCRIBER] NHAN SU KIEN");
        Console.WriteLine($"Pattern: {pattern}");
        Console.WriteLine(
            $"Routing Key: {eventArgs.RoutingKey}");

        Console.WriteLine($"EventId: {eventId}");
        Console.WriteLine($"Version: {eventVersion}");
        Console.WriteLine($"Payload: {root}");

        Console.WriteLine(
            $"Thoi gian: {DateTime.Now:HH:mm:ss}");

        Console.WriteLine("------------------------------------");

        // Mô phỏng thời gian xử lý
        await Task.Delay(500);

        // Xác nhận đã xử lý thành công
        await channel.BasicAckAsync(
            eventArgs.DeliveryTag,
            multiple: false);

        Console.WriteLine("[ACK] Xu ly thanh cong.");
    }
    catch (Exception ex) when (
        ex is JsonException ||
        ex is InvalidOperationException ||
        ex is KeyNotFoundException)
    {
        Console.WriteLine(
            $"[NACK] Du lieu khong hop le: {ex.Message}");

        await channel.BasicNackAsync(
            eventArgs.DeliveryTag,
            multiple: false,
            requeue: false);
    }
};

// Bắt đầu lắng nghe sự kiện
await channel.BasicConsumeAsync(
    queue: queue.QueueName,
    autoAck: false,
    consumer: consumer);

Console.WriteLine("[SUBSCRIBER] Da ket noi RabbitMQ.");
Console.WriteLine($"Pattern: {pattern}");
Console.WriteLine($"Queue: {queue.QueueName}");
Console.WriteLine("Dang cho su kien...");
Console.WriteLine("Nhan Ctrl+C de dung.");

await Task.Delay(Timeout.Infinite);
