# MinIO n'est plus distribue (images Docker Hub/Quay retirees, binaires dl.min.io en 410 Gone).
# On compile donc le serveur et le client mc depuis les sources officielles, a des commits fixes
# (reproductibilite). Les tags RELEASE.* ne sont pas des versions semver pour `go install`,
# d'ou l'usage du hash de commit.
#   minio : RELEASE.2025-10-15T17-29-55Z
#   mc    : RELEASE.2025-08-13T08-35-41Z
FROM golang:1.24-alpine AS build
ARG MINIO_COMMIT=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a
ARG MC_COMMIT=d6541ea280b73a834b64d4097e21f2be77676104
RUN apk add --no-cache git
ENV CGO_ENABLED=0 GOBIN=/out
RUN go install github.com/minio/minio@${MINIO_COMMIT} \
 && go install github.com/minio/mc@${MC_COMMIT}

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /out/minio /usr/bin/minio
COPY --from=build /out/mc /usr/bin/mc
EXPOSE 9000 9001
VOLUME /data
ENTRYPOINT ["/usr/bin/minio"]
CMD ["server", "/data", "--console-address", ":9001"]
