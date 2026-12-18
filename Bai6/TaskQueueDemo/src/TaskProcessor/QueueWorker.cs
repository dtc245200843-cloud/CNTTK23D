using System.Text;
using System.Text.Json;
using Messaging.Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace TaskProcessor;

public sealed class QueueWorker(
    IConnection connection,
    IConfiguration configuration,
    ILogger<QueueWorker> logger) : BackgroundService
{
    private readonly string _name = configuration["Worker:Name"] ?? "W1";
    private readonly int _delaySeconds = configuration.GetValue("Worker:DelaySeconds", 2);
    private readonly ushort _prefetch = configuration.GetValue<ushort>("Worker:PrefetchCount", 1);
    private int _done;
    private int _nacks;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(QueueNames.TaskQueue, durable: true,
            exclusive: false, autoDelete: false);

        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: _prefetch, global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var json = Encoding.UTF8.GetString(ea.Body.Span);

            TaskMessage? task;
            try
            {
                task = JsonSerializer.Deserialize<TaskMessage>(json);
            }
            catch (JsonException)
            {
                task = null;
            }

            if (task is null)
            {
                _nacks++;
                logger.LogWarning("[{W}] Thong diep hong, tu choi (nack, requeue=false): {Json}", _name, json);
                await channel.BasicNackAsync(ea.DeliveryTag, false, requeue: false);
                return;
            }

            if (task.TaskName.Contains("tam-thoi") && !ea.Redelivered)
            {
                _nacks++;
                logger.LogWarning("[{W}] {Id} loi tam thoi -> nack, requeue=true (tra lai hang doi)", _name, task.TaskId);
                await channel.BasicNackAsync(ea.DeliveryTag, false, requeue: true);
                return;
            }

            var delay = task.Priority >= 3 ? 1 : _delaySeconds;
            logger.LogInformation("[{W}] Nhan {Id}: {Name} (uu tien {P}){Re} -> dang xu ly {D}s...",
                _name, task.TaskId, task.TaskName, task.Priority, ea.Redelivered ? " (GIAO LAI)" : "", delay);

            await Task.Delay(TimeSpan.FromSeconds(delay));

            _done++;
            logger.LogInformation("[{W}] Xong {Id} -> ack. Tong da xu ly: {N}", _name, task.TaskId, _done);
            await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
        };

        await channel.BasicConsumeAsync(QueueNames.TaskQueue, autoAck: false, consumer: consumer);

        logger.LogInformation("[{W}] Dang lang nghe '{Q}'. Nhan Ctrl+C de dung.", _name, QueueNames.TaskQueue);

        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation("[{W}] Dung worker: {Done} viec xong, {Nack} lan nack", _name, _done, _nacks);
        }
    }
}