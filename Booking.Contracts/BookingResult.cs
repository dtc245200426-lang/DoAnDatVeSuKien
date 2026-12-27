// BÀI 7.2 - EVENT CONTRACT VÀ TOPIC EXCHANGE
// Đề tài 03: Hệ thống đặt vé sự kiện phân tán

public static class Topics
{
    // Tên Topic Exchange dùng chung
    public const string Exchange = "ticket.events";

    // Hàng đợi nhận thông báo kết quả đặt vé
    public const string Queue = "ticket.notifications";

    // Nhận các sự kiện đặt vé có hai phân đoạn
    public const string Pattern = "booking.*";
}

// Cấu trúc sự kiện kết quả đặt vé
public sealed record BookingResult(
    string MessageId,
    int Version,
    int BookingId,
    int EventId,
    string Status,
    string Message,
    DateTime UpdatedAt)
{
    // Tự động tạo Routing Key theo trạng thái đơn
    public string RoutingKey =>
        "booking." + Status.ToLowerInvariant();
}