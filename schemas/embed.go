package schemas

import "embed"

//go:embed workflow.schema.json nodes/*.json
var FS embed.FS

const WorkflowSchemaFile = "workflow.schema.json"
