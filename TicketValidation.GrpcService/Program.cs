using Microsoft.AspNetCore.Server.Kestrel.Core;
using TicketValidation.GrpcService.Services;

var builder = WebApplication.CreateBuilder(args);

builder.WebHost.ConfigureKestrel(options =>
{
    options.ListenLocalhost(5101, listen =>
        listen.Protocols = HttpProtocols.Http2);
});

builder.Services.AddGrpc();

var app = builder.Build();

app.MapGrpcService<TicketValidationService>();
app.MapGet("/", () => "TicketValidation.GrpcService dang chay tren HTTP/2 cong 5101.");

app.Run();