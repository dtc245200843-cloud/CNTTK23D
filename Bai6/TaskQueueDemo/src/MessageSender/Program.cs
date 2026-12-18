using System.Text;
using System.Text.Json;
using Messaging.Contracts;
using RabbitMQ.Client;

var hostName = Environment.GetEnvironmentVariable("RabbitMQ__HostName")
               ?? "localhost";

var factory = new ConnectionFactory { HostName = hostName };
await using var connection = await factory.CreateConnectionAsync("MessageSender");
await using var channel = await connection.CreateChannelAsync();

await channel.QueueDeclareAsync(
    queue: QueueNames.TaskQueue,
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null);

// Gửi thông điệp hỏng (không phải JSON) để thử nack
if (args.Length > 0 && args[0] == "hong")
{
    var bad = Encoding.UTF8.GetBytes("{ day-khong-phai-json");
    await channel.BasicPublishAsync(string.Empty, QueueNames.TaskQueue, false,
        new BasicProperties { Persistent = true }, bad);
    Console.WriteLine("Da gui 1 thong diep hong.");
    return;
}

var count = args.Length > 0 ? int.Parse(args[0]) : 5;
var taskName = args.Length > 1 ? args[1] : "Cham bai";
var priority = args.Length > 2 ? int.Parse(args[2]) : 1;

for (var i = 1; i <= count; i++)
{
    var message = new TaskMessage(
        TaskId: $"TASK-{i:0000}",
        TaskName: $"{taskName} {i}",
        Priority: priority,
        CreatedAt: DateTimeOffset.UtcNow);

    var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message));

    var props = new BasicProperties
    {
        ContentType = "application/json",
        MessageId = message.TaskId,
        Persistent = true
    };

    await channel.BasicPublishAsync(
        exchange: string.Empty,
        routingKey: QueueNames.TaskQueue,
        mandatory: false,
        basicProperties: props,
        body: body);

    Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] Da gui {message.TaskId}: {message.TaskName} ({body.Length} byte)");
}

Console.WriteLine($"Xong. Da dua {count} cong viec vao '{QueueNames.TaskQueue}' tai {hostName}. Khong cho ai xu ly!");