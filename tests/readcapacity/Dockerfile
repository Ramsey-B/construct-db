FROM json-storage-query-decision:local AS application
COPY --chmod=755 capacity-app /usr/local/bin/json-collections
COPY --chmod=755 lake-compact /usr/local/bin/lake-compact
COPY build-receipt.txt /usr/local/share/constructdb/build-receipt.txt
RUN awk -F= '$1=="api_sha256" {print $2 "  /usr/local/bin/json-collections"}' /usr/local/share/constructdb/build-receipt.txt | sha256sum -c -
RUN awk -F= '$1=="maintenance_sha256" {print $2 "  /usr/local/bin/lake-compact"}' /usr/local/share/constructdb/build-receipt.txt | sha256sum -c -

FROM application AS capacity
RUN ln -sf /usr/local/bin/json-collections /capacity-app
ENTRYPOINT ["/capacity-app"]
