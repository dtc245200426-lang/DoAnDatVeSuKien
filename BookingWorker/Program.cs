using BookingWorker;
using Microsoft.EntityFrameworkCore;

var builder = Host.CreateApplicationBuilder(args);

// ============================================
// BÀI 8.2 - CẤU HÌNH BOOKING WORKER
// Hệ thống đặt vé sự kiện phân tán
// ============================================

// Cấu hình Graceful Shutdown
builder.Services.Configure<HostOptions>(options =>
{
    options.ShutdownTimeout = TimeSpan.FromSeconds(30);
});

// Kết nối SQL Server
// Hỗ trợ cấu hình bằng biến môi trường Docker
builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseSqlServer(
        builder.Configuration.GetConnectionString(
            "DefaultConnection")));

// Đăng ký Background Service
builder.Services.AddHostedService<Worker>();

// Khởi tạo ứng dụng
var host = builder.Build();

// Lấy dịch vụ quản lý vòng đời
var lifetime = host.Services
    .GetRequiredService<IHostApplicationLifetime>();

// Ghi log khi khởi động
var logger = host.Services
    .GetRequiredService<ILogger<Worker>>();

lifetime.ApplicationStarted.Register(() =>
{
    logger.LogInformation(
        "[BAI 8] BookingWorker da khoi dong. PID: {Pid}",
        Environment.ProcessId);
});

// Ghi log khi bắt đầu dừng
lifetime.ApplicationStopping.Register(() =>
{
    logger.LogInformation(
        "[BAI 8] BookingWorker dang dung an toan...");
});

// Ghi log khi đã dừng
lifetime.ApplicationStopped.Register(() =>
{
    logger.LogInformation(
        "[BAI 8] BookingWorker da dung.");
});

// Chạy Worker
await host.RunAsync();