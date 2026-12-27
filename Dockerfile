# First stage
FROM mcr.microsoft.com/dotnet/sdk:10.0-noble@sha256:20ea3ff66cb468380b277c332b64cf816a385e44179a11f43fbd9385de4b0f60 AS build
WORKDIR /build

COPY kafka-dedup-dotnet.csproj .
RUN dotnet restore -p:Configuration=Release

COPY . .
RUN dotnet publish -c Release -o /app --no-restore

# Final stage — chiseled-extra: distroless, rootless ($APP_UID), no shell/package manager.
# "extra" adds ICU/tzdata + ca-certificates over the base chiseled image. This is a console app,
# but the Coflnet.Core package pulls in a Microsoft.AspNetCore.App framework reference, so it
# needs the aspnet runtime image (same base SkyApi uses), not the plain runtime one.
FROM mcr.microsoft.com/dotnet/aspnet:10.0-noble-chiseled-extra@sha256:d423e62cc92855b5bfcd0ddde7d03d11731d5e689ec82f7e93a1756302a400a8
WORKDIR /app
COPY --from=build --chown=$APP_UID:$APP_UID /app ./

ENV DOTNET_RUNNING_IN_CONTAINER=true \
    HOME=/tmp \
    TMPDIR=/tmp

USER $APP_UID

ENTRYPOINT ["dotnet", "kafka-dedup-dotnet.dll"]
