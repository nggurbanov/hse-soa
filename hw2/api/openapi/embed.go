package openapi

import _ "embed"

//go:generate sh -c "cd ../.. && mkdir -p internal/generated && go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@v2.4.1 -config api/openapi/oapi-codegen.yaml api/openapi/marketplace.yaml"

//go:embed marketplace.yaml
var SpecYAML []byte
