.PHONY: openapi

openapi:
	openapi-python-client generate --url https://docs.immich.app/openapi.json
	rm -rf immich_client/
	mv immich-client/immich_client .
	rm -rf immich-client
