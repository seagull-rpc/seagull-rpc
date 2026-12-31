package genconfig

// ReservedService reports names used by the composition API. Reject them
// before scaffolding a service and before publishing generated code.
func ReservedService(name string) bool {
	switch name {
	case "GetRole", "Factory", "NewFactory", "Close", "NodeFlags", "NodeServerKey", "NodeClient", "NodeServer", "ApplicationVersion",
		"Register", "RegisterLocal", "ServeNodes", "Gateway":
		return true
	}
	return false
}
