# ============================================
# BAI 8 - DOCKERFILE TICKET API
# Multi-stage Build - .NET 10
# ============================================

# GIAI DOAN 1: BUILD
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build

# Thu muc lam viec
WORKDIR /src

# Sao chep ma nguon
COPY . .

# Khoi phuc thu vien NuGet
RUN dotnet restore "TicketAPI/TicketAPI.csproj"

# Bien dich va dong goi ung dung
RUN dotnet publish "TicketAPI/TicketAPI.csproj" \
    -c Release \
    -o /out \
    --no-restore \
    --no-self-contained

# ============================================
# GIAI DOAN 2: RUNTIME
# ============================================

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime

WORKDIR /app

# Sao chep ket qua tu giai doan build
COPY --from=build /out .

# Cau hinh cong HTTP trong container
ENV ASPNETCORE_HTTP_PORTS=8080

# Cong ung dung
EXPOSE 8080

# Chay bang user khong co quyen root
USER app

# Khoi dong TicketAPI
ENTRYPOINT ["dotnet", "TicketAPI.dll"]