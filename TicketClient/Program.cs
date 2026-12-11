using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR.Client;

var baseUrl = "http://localhost:5053";
using var http = new HttpClient { BaseAddress = new Uri(baseUrl) };

// BƯỚC 1: KẾT NỐI SIGNALR HUB
var hubConnection = new HubConnectionBuilder()
    .WithUrl($"{baseUrl}/hubs/bookings")
    .WithAutomaticReconnect()
    .Build();

var statusReceivedTcs = new TaskCompletionSource<bool>();

hubConnection.On<BookingStatusNotification>("BookingStatusChanged", notification =>
{
    Console.WriteLine();
    Console.WriteLine($"[SIGNALR THỜI GIAN THỰC] Đơn đặt vé #{notification.BookingId}");
    Console.WriteLine($"  -> Trạng thái mới: {notification.Status}");
    Console.WriteLine($"  -> Thông báo: {notification.Message}");
    statusReceivedTcs.TrySetResult(true);
});

await hubConnection.StartAsync();
Console.WriteLine("1. Đã kết nối SignalR Hub thành công!");

// BƯỚC 2: TRUY VẤN GRAPHQL
Console.WriteLine("\n2. Kiểm thử truy vấn GraphQL (/graphql):");
var compactQuery = """
query {
  events {
    id
    name
    availableTickets
  }
}
""";
await SendGraphqlQueryAsync(http, "Truy vấn rút gọn (id, name, availableTickets)", compactQuery);

// BƯỚC 3: KIỂM THỬ LỖI NGHIỆP VỤ TỪ gRPC VALIDATOR (BÀI 5)
Console.WriteLine("\n3. Kiểm thử đặt 15 vé (vượt quá giới hạn 10 vé để quan sát lỗi gRPC InvalidArgument):");
var invalidBooking = new BookingRequest(EventId: 1, CustomerName: "Nguyen Van A", Quantity: 15);
var invalidResponse = await http.PostAsJsonAsync("/api/bookings", invalidBooking);
var invalidBody = await invalidResponse.Content.ReadAsStringAsync();
Console.WriteLine($"  -> HTTP {(int)invalidResponse.StatusCode}: {invalidBody}");

// BƯỚC 4: ĐẶT VÉ HỢP LỆ -> gRPC -> RABBITMQ -> SIGNALR
Console.WriteLine("\n4. Đang gửi yêu cầu đặt 2 vé hợp lệ cho sự kiện ID = 1...");
var bookingRequest = new BookingRequest(EventId: 1, CustomerName: "Nguyen Van A", Quantity: 2);
var postResponse = await http.PostAsJsonAsync("/api/bookings", bookingRequest);
postResponse.EnsureSuccessStatusCode();

var createdBooking = await postResponse.Content.ReadFromJsonAsync<BookingCreatedResponse>();
if (createdBooking is not null)
{
    Console.WriteLine($"  -> Đã tạo đơn #{createdBooking.Id} | Trạng thái: {createdBooking.Status}");
    Console.WriteLine($"  -> [gRPC Validator] {createdBooking.ValidationNote}");

    await hubConnection.InvokeAsync("WatchBooking", createdBooking.Id);

    Console.WriteLine("5. Đang chờ BookingWorker xử lý qua RabbitMQ và đẩy kết quả qua SignalR...");
    await Task.WhenAny(statusReceivedTcs.Task, Task.Delay(TimeSpan.FromSeconds(10)));
}

await hubConnection.StopAsync();

static async Task SendGraphqlQueryAsync(HttpClient http, string title, string query)
{
    Console.WriteLine($"  [{title}]");
    var response = await http.PostAsJsonAsync("/graphql", new GraphqlRequest(query));
    var body = await response.Content.ReadFromJsonAsync<GraphqlResponse>();

    if (!response.IsSuccessStatusCode)
    {
        Console.WriteLine($"  Loi {(int)response.StatusCode}: {string.Join(", ", body?.Errors ?? [])}");
        return;
    }

    var formattedJson = JsonSerializer.Serialize(
        body?.Data,
        new JsonSerializerOptions { WriteIndented = true });
    Console.WriteLine(formattedJson);
}

record GraphqlRequest(string Query);
record GraphqlResponse(JsonElement? Data, string[]? Errors);
record BookingRequest(int EventId, string CustomerName, int Quantity);
record BookingCreatedResponse(
    int Id,
    int EventId,
    string CustomerName,
    int Quantity,
    string Status,
    double TotalAmount,
    string ValidationNote);
record BookingStatusNotification(int BookingId, int EventId, string Status, string Message, DateTime UpdatedAt);