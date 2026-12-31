# Shared server and worker configuration

`seagull new` creates a package at `<module>/seagull` with a [small loader](../cmd/seagull/templates/seagull/config.go.tmpl). It embeds `seagull/config/` using `//go:embed config`. Each application defines its filenames, field types, and validation rules. Worker placement is declared separately with `rpc.NewNode`.

For example, `seagull/config/chat.json` can contain the following settings.

```json
{
  "database": { "path": "chat.db" },
  "queue": { "limit": 512 }
}
```

The equivalent `seagull/config/chat.ini` contains these sections.

```ini
[database]
path=chat.db

[queue]
limit=512
```

Import `"example.org/project/seagull"` using your module path, then define a configuration type in your application.

```go
type Settings struct {
    Database struct {
        Path string `json:"path" ini:"path"`
    } `json:"database" ini:"database"`
    Queue struct {
        Limit int `json:"limit" ini:"limit"`
    } `json:"queue" ini:"queue"`
}

func readSettings() (Settings, error) {
    cfg, err := seagull.Load[Settings]("chat.ini")
    if err != nil {
        return Settings{}, err
    }
    if cfg.Queue.Limit <= 0 {
        return Settings{}, errors.New("queue.limit must be positive")
    }
    return cfg, nil
}
```

To load JSON, change the filename. You can also call `config.Load[T](files fs.FS, name string)` directly with your own `embed.FS` or a `fstest.MapFS`. Each load returns a fresh value. The JSON loader uses `encoding/json`. INI expects a struct and uses `ini.StrictMapTo`. Unknown fields are ignored and absent fields retain zero values. Validate required fields after loading. Read and decode errors return the zero value and include the filename. Use relative names, forward slashes, and paths without `..`.

## Deploy configuration changes

1. Put shared, non-secret files in `seagull/config/`. Call the loader from factory methods that use the settings. Projects without embedded settings can omit the import.
2. Run `go tool seagull build` and deploy the new executables. The binaries carry the configuration, so deployment does not require the source directory. Editing that directory affects only future builds.
3. Add application-specific overrides when needed. The [chat factory](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/factory.go) reads `chat.json` unless the operator supplies `-db`. Each process resolves relative paths from its own working directory. A shared path string does not copy data between hosts.

Every binary using the loader contains the entire embedded directory. The extension only determines how the loader decodes a file. Keep passwords, private keys, credentials, and server-only files elsewhere. `seagull/clients.json` and `seagull/rpcgen.json` are generator inputs. A worker's `-config` flag points to its individual credential.

The [integration test](../cmd/seagull/embedded_test.go) removes the source directory after building, then checks results and process IDs from a real server and a separate worker.
