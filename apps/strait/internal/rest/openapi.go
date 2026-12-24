package rest

import (
	"bytes"
	"compress/gzip"
	"net/http"
	"reflect"
	"strings"
	"sync"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humachi"
	"github.com/go-chi/chi/v5"
	"github.com/samber/lo"
)

// openAPISpec is one OpenAPI document, and the same compressed.
type openAPISpec struct {
	json, gzip []byte
}

// openAPISpecs are the documents of the operations. The one of the instance names routes that a caller without the
// internal secret must not learn of, so nothing of it is in the public one.
type openAPISpecs struct {
	public, instance openAPISpec
}

// The documents are the same for every server, because they come from the types and the words of the operations only.
// They are made once for each process: that reads every type by reflection, and the tests start hundreds of servers.
var (
	cachedOpenAPIOnce sync.Once
	cachedOpenAPI     openAPISpecs
)

func (t *Table) openAPI() openAPISpecs {
	cachedOpenAPIOnce.Do(func() {
		// Replace Huma's default RFC 9457 ErrorModel with the Strait
		// ErrorResponse envelope. Must run before huma.Register calls so
		// the generated spec references the correct error schema.
		installHumaErrorOverride()
		cachedOpenAPI = t.buildOpenAPI()
	})
	return cachedOpenAPI
}

func (t *Table) buildOpenAPI() openAPISpecs {
	ofInstance := func(op *operation, _ int) bool { return op.plane == PlaneInstance }
	return openAPISpecs{
		public: writeOpenAPI(lo.Reject(t.ops, ofInstance), "Strait API",
			"Production-grade job orchestration platform for background jobs and pipelines."),
		instance: writeOpenAPI(lo.Filter(t.ops, ofInstance), "Strait instance API",
			"What the operator of an instance does with the internal secret. Every other caller gets 404."),
	}
}

func writeOpenAPI(ops []*operation, title, description string) openAPISpec {
	humaConfig := huma.DefaultConfig(title, "2.0.0")
	humaConfig.Info.Description = description
	humaConfig.Servers = []*huma.Server{
		{URL: "http://localhost:8080", Description: "Local self-hosted instance"},
	}
	humaConfig.Components.SecuritySchemes = map[string]*huma.SecurityScheme{
		securitySchemeBearer: {
			Type:         "http",
			Scheme:       "bearer",
			Description:  "API key passed as Bearer token. A dashboard session token is also accepted; it acts in the project it names unless X-Project-Id names another the person belongs to.",
			BearerFormat: "strait_...",
		},
		securitySchemeInternalSecret: {
			Type:        "apiKey",
			In:          "header",
			Name:        "X-Internal-Secret",
			Description: "Internal service-to-service authentication",
		},
	}
	humaConfig.DocsPath = ""
	humaConfig.OpenAPIPath = ""
	api := humachi.New(chi.NewRouter(), humaConfig)
	for _, op := range ops {
		op.document(api, op.openAPI())
	}
	describeDispatchFailure(api)
	describeNullsOfChanges(api, ops)
	spec, _ := api.OpenAPI().MarshalJSON()
	return openAPISpec{json: spec, gzip: gzipBytes(spec)}
}

func gzipBytes(src []byte) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(src); err != nil {
		_ = zw.Close()
		return nil
	}
	if err := zw.Close(); err != nil {
		return nil
	}
	return buf.Bytes()
}

// describeNullsOfChanges says in the document which fields of a change take null, which empties them (clearNullFields).
// A body type that a request of another method has too is left as it is: there a null leaves the field alone.
func describeNullsOfChanges(api huma.API, ops []*operation) {
	methods := map[reflect.Type][]string{}
	for _, op := range ops {
		if body, ok := bodyType(op.in); ok {
			methods[body] = append(methods[body], op.method)
		}
	}
	schemas := api.OpenAPI().Components.Schemas
	for body, used := range methods {
		if lo.Uniq(used)[0] != http.MethodPatch || len(lo.Uniq(used)) != 1 {
			continue
		}
		if schema := schemas.SchemaFromRef(schemas.Schema(body, true, "").Ref); schema != nil {
			describeNullsOf(body, schema)
		}
	}
}

// describeNullsOf marks each field of a body that a null clears.
func describeNullsOf(body reflect.Type, schema *huma.Schema) {
	for field := range body.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		property, ok := schema.Properties[name]
		if !ok || !takesNull(field) {
			continue
		}
		if property.Ref != "" {
			schema.Properties[name] = &huma.Schema{AnyOf: []*huma.Schema{property, {Type: jsonNull}}}
			continue
		}
		if property.Type == "" {
			// A field of any JSON takes null already. Marked nullable, it would name a type without a name.
			continue
		}
		property.Nullable = true
	}
}

// takesNull reports whether clearNullFields empties field for a null, and does not refuse it.
func takesNull(field reflect.StructField) bool {
	return clearField(reflect.New(field.Type).Elem(), field.Tag.Get("patch") == "set")
}

// bodyType is the type of the body of an input, when it has one that is a struct.
func bodyType(in reflect.Type) (reflect.Type, bool) {
	for in != nil && in.Kind() == reflect.Pointer {
		in = in.Elem()
	}
	if in == nil || in.Kind() != reflect.Struct {
		return nil, false
	}
	field, ok := in.FieldByName("Body")
	if !ok {
		return nil, false
	}
	body := field.Type
	for body.Kind() == reflect.Pointer {
		body = body.Elem()
	}
	return body, body.Kind() == reflect.Struct
}
