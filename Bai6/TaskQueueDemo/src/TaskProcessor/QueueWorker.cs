using System.Text;
using System.Text.Json;
using Messaging.Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace TaskProcessor;

public class QueueWorker(
    IConnection connection,
    IConfiguration configuration,
    ILogger<QueueWorker> logger) : BackgroundService
{
    private readonly string _workerName = configuration["Worker:Name"] ?? "W1";
    private readonly int _delaySeconds = configuration.GetValue<int>("Worker:DelaySeconds", 2);
    private readonly ushort _prefetchCount = configuration.GetValue<ushort>("Worker:PrefetchCount", 1);
    private int _done = 0;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // (1) Tạo kênh từ connection singleton
        var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        // (2) Khai báo hàng đợi (cùng tham số durable: true với bên gửi)
        await channel.QueueDeclareAsync(
            queue: QueueNames.TaskQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        // Thiết lập prefetch: mỗi worker chỉ cầm tối đa N việc chưa xong
        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: _prefetchCount,
            global: false,
            cancellationToken: stoppingToken);

        // (3) Đăng ký consumer nhận thông điệp (cơ chế notify)
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var json = Encoding.UTF8.GetString(ea.Body.Span);
            TaskMessage? task = null;

            try
            {
                task = JsonSerializer.Deserialize<TaskMessage>(json);
            }
            catch
            {
                // JSON hỏng -> rơi xuống nhánh task is null
            }

            // Trường hợp 3: Thông điệp hỏng -> từ chối và bỏ (requeue: false)
            if (task is null)
            {
                logger.LogWarning("[{W}] Thong diep hong, tu choi (nack, requeue=false): {Json}", _workerName, json);
                await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);
                return;
            }

            // Trường hợp 2: Giả lập lỗi tạm thời -> trả lại hàng đợi (requeue: true)
            if (task.TaskName.Contains("tam-thoi", StringComparison.OrdinalIgnoreCase) && !ea.Redelivered)
            {
                logger.LogWarning("[{W}] {Id} loi tam thoi -> nack, requeue=true (tra lai hang doi)", _workerName, task.TaskId);
                await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true);
                return;
            }

            var redeliveredNote = ea.Redelivered ? " (GIAO LAI)" : "";
            logger.LogInformation("[{W}] Nhan {Id}: {Name}{Note} -> dang xu ly {Delay}s...",
                _workerName, task.TaskId, task.TaskName, redeliveredNote, _delaySeconds);

            await Task.Delay(TimeSpan.FromSeconds(_delaySeconds), stoppingToken);

            // Trường hợp 1: Xử lý xong -> xác nhận (ACK) để broker xóa thông điệp
            await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
            _done++;
            logger.LogInformation("[{W}] Xong {Id} -> ack. Tong da xu ly: {Done}", _workerName, task.TaskId, _done);
        };

        // (4) Bắt đầu lắng nghe với autoAck: false
        await channel.BasicConsumeAsync(
            queue: QueueNames.TaskQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        // (5) Giữ worker chạy nền cho đến khi dừng (Ctrl+C)
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }
}