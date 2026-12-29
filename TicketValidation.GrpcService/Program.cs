using Microsoft.AspNetCore.Server.Kestrel.Core;
using TicketValidation.GrpcService.Services;

var builder = WebApplication.CreateBuilder(args);

// ============================================
// BÀI 8.2 - CẤU HÌNH VẬN HÀNH DỊCH VỤ
// Đề tài 03: Hệ thống đặt vé sự kiện phân tán
// ============================================

// Cấu hình thời gian dừng dịch vụ an toàn
builder.Services.Configure<HostOptions>(options =>
{
    options.ShutdownTimeout = TimeSpan.FromSeconds(30);
});

// Đọc cấu hình từ biến môi trường
bool listenAll =
    builder.Configuration.GetValue<bool>("Grpc:ListenAll");

// Cấu hình Kestrel cho gRPC sử dụng HTTP/2
builder.WebHost.ConfigureKestrel(options =>
{
    if (listenAll)
    {
        // Bài 8 - Chạy trong Docker Container
        options.ListenAnyIP(5101, listen =>
        {
            listen.Protocols = HttpProtocols.Http2;
        });
    }
    else
    {
        // Chạy trực tiếp trên máy tính như bài 7
        options.ListenLocalhost(5101, listen =>
        {
            listen.Protocols = HttpProtocols.Http2;
        });
    }
});

// Đăng ký dịch vụ gRPC
builder.Services.AddGrpc();

var app = builder.Build();

// Ánh xạ dịch vụ kiểm tra đặt vé
app.MapGrpcService<TicketValidationService>();

// Endpoint kiểm tra thông tin dịch vụ qua HTTP/2
app.MapGet("/", () =>
    "TicketValidation.GrpcService dang chay tai cong 5101");

// Ghi log khi dịch vụ khởi động
app.Lifetime.ApplicationStarted.Register(() =>
{
    app.Logger.LogInformation(
        "[BAI 8] gRPC Service da khoi dong. " +
        "Port: {Port} | ListenAll: {ListenAll}",
        5101,
        listenAll);
});

// Ghi log khi bắt đầu dừng dịch vụ
app.Lifetime.ApplicationStopping.Register(() =>
{
    app.Logger.LogInformation(
        "[BAI 8] Dang dung gRPC Service an toan...");
});

// Ghi log khi đã dừng hoàn toàn
app.Lifetime.ApplicationStopped.Register(() =>
{
    app.Logger.LogInformation(
        "[BAI 8] gRPC Service da dung.");
});

app.Run();