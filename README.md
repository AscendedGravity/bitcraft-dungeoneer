# bitcraft-dungeoneer

Quick instructions for configuring and running dungeoneer.

## Setup config.json

1. Edit `config.json` and fill in the required fields:
- `webhook_url`: the Discord webhook URL the program will POST updates to. (Optional)
- `entity_name`: a map of dungeon entity IDs (as strings) to friendly names. Example:
  {
    "576460752417271665": "Blood",
    "576460752417259567": "Goat"
  }
- `cluster_url`: URL of the spacetimedb cluster (the example uses the public early access URL).
- `region`: the cluster region identifier (e.g. `bitcraft-8`).
- `token`: API token used to authenticate with the cluster (required) without the Bearer prefix.

## Run the program

You can run the program from the project root using Cargo:

```powershell
# Build and run in debug mode
cargo run

# Or build release and run the optimized executable
cargo build --release

# run the produced executable (PowerShell)
Start-Process -FilePath .\target\release\dungeoneer.exe
```
