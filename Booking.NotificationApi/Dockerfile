# ============================================
# BAI 8 - DOCKERFILE NOTIFICATION API
# RabbitMQ va SignalR
# ============================================

# Giai doan 1: Build
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build

WORKDIR /src

COPY . .

RUN dotnet restore "Booking.NotificationApi/Booking.NotificationApi.csproj"

RUN dotnet publish "Booking.NotificationApi/Booking.NotificationApi.csproj" \
    -c Release \
    -o /out \
    --no-restore \
    --no-self-contained

# Giai doan 2: Runtime
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime

WORKDIR /app

COPY --from=build /out .

# Cong HTTP trong container
ENV ASPNETCORE_HTTP_PORTS=8080

EXPOSE 8080

USER app

ENTRYPOINT ["dotnet", "Booking.NotificationApi.dll"]