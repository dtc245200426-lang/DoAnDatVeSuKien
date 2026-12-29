# ============================================
# BAI 8 - DOCKERFILE REALTIME CLIENT
# SignalR Client - .NET 10
# ============================================

# Giai doan 1: Build
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build

WORKDIR /src

COPY . .

RUN dotnet restore "Booking.RealtimeClient/Booking.RealtimeClient.csproj"

RUN dotnet publish "Booking.RealtimeClient/Booking.RealtimeClient.csproj" \
    -c Release \
    -o /out \
    --no-restore \
    --no-self-contained

# Giai doan 2: Runtime
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime

WORKDIR /app

COPY --from=build /out .

# Thoi gian cho ket qua SignalR
ENV WaitSeconds=15

USER app

ENTRYPOINT ["dotnet", "Booking.RealtimeClient.dll"]