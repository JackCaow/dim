use super::PluginOperations;
use dim_agent_capabilities::{
    host::{HostFuture, ToolExecutionContext},
    tool_registry::{ToolContribution, ToolHandler, ToolRegistry, definition},
};
use dim_agent_runtime::{Names, SessionScope};
use dim_agent_types::{ToolCall, ToolResult, ToolSource};
use rutis::Ctx;
use rutis::host::{BoxFuture, CtxHost, DynPlugin, Effect, Key, TypeKey};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub(crate) struct PluginTools {
    tools: Key<ToolRegistry>,
    config: Key<SessionScope>,
    operations: PluginOperations,
}

impl PluginTools {
    pub fn new(names: &Names<'_>, operations: PluginOperations) -> rutis::Result<Self> {
        Ok(Self {
            tools: names.key()?,
            config: names.key()?,
            operations,
        })
    }
}

const COMMANDS: [(&str, &str, &str); 9] = [
    (
        "list",
        "list",
        "Lists plugins by name: the candidates of each name (\"builtin\", \"default\" or an installed id), the one in use, whether it is off or locked, and its load status (running, pending, failed, stopped, off).",
    ),
    (
        "install",
        "install <path|git-url> [--ref R] [--id ID] [--no-enable] | install --optional <name> [--id ID] [--no-enable]",
        "Installs the plugin directory at <path> (relative to the Session's working directory; used in place; quote a path with spaces, a backslash is taken as is) or clones <git-url> (https:// or ssh://, optionally at --ref), and turns it on unless --no-enable. --optional installs a plugin this release ships but does not install, by its name, together with the dependencies its lock lists. The directory has a dim-plugin.json manifest. The id defaults to the manifest name lowercased; give --id when it is taken. The result has the id, name and load status.",
    ),
    (
        "enable",
        "enable <name> [--use ID|builtin|default]",
        "Turns a plugin name on. --use switches which plugin the name uses: an installed id, the built-in plugin or the default plugin of that name.",
    ),
    ("disable", "disable <name>", "Turns a plugin name off."),
    (
        "reload",
        "reload <name>",
        "Reloads the plugin a name uses after its files changed: the manifest is read again, the entry module is imported again (not the modules it imports) and its tools are replaced from the next model request.",
    ),
    (
        "update",
        "update <id>",
        "Fetches the latest commit of an installed Git plugin's ref and loads it.",
    ),
    (
        "remove",
        "remove <id>",
        "Removes an installed plugin. A name that used it falls back to its built-in or default plugin, if any.",
    ),
    (
        "config",
        "config <name> [set <key> <value>]",
        "Without set: shows the business configuration of the plugin a name uses, each Settings source it registered while running, with its user document, JSON Schema and user-only fields. A member the schema marks writeOnly (a secret) is left out of the document and its JSON Pointer listed in writeOnlySet when it holds a value. With set: replaces the top-level member <key> of that document (write <source>.<key> when the plugin has several sources) with <value>, parsed as JSON or else taken as a string; quote a value with spaces. Settings checks the schema and handles concurrent updates internally; user-only fields, and members that are or contain writeOnly ones, are changed only by the user. The plugin reads the new value when it next needs it, without a restart.",
    ),
    (
        "help",
        "help [command]",
        "Shows the commands, or one command's usage and details.",
    ),
];

fn usage(command: &str) -> Option<String> {
    COMMANDS
        .iter()
        .find(|(name, ..)| *name == command)
        .map(|(_, line, detail)| format!("Usage: {line}\n{detail}"))
}

fn commands() -> String {
    let lines: Vec<_> = COMMANDS.iter().map(|(_, line, _)| *line).collect();
    format!(
        "Commands: {}. Run `help <command>` for a command's details.",
        lines.join(" | ")
    )
}

enum Command {
    Method(&'static str, Value),
    Config {
        name: String,
        set: Option<(String, Value)>,
    },
    Help(Option<String>),
}

#[derive(Clone, Copy)]
enum Malformed {
    Usage(&'static str),
    Unknown,
}

fn words(command: &str) -> Option<Vec<String>> {
    let (mut words, mut word, mut quote) = (Vec::new(), None::<String>, None);
    for ch in command.chars() {
        match quote {
            Some(open) if ch == open => quote = None,
            Some(_) => word.get_or_insert_default().push(ch),
            None if ch == '\'' || ch == '"' => {
                quote = Some(ch);
                word.get_or_insert_default();
            }
            None if ch.is_whitespace() => words.extend(word.take()),
            None => word.get_or_insert_default().push(ch),
        }
    }
    if quote.is_some() {
        return None;
    }
    words.extend(word);
    Some(words)
}

impl Command {
    fn parse(command: &str, cwd: &str) -> Result<Self, Malformed> {
        let words = words(command).ok_or(Malformed::Unknown)?;
        let Some((first, rest)) = words.split_first() else {
            return Err(Malformed::Unknown);
        };
        let name = COMMANDS
            .iter()
            .map(|(name, ..)| *name)
            .find(|name| name == first)
            .ok_or(Malformed::Unknown)?;
        let malformed = Malformed::Usage(name);
        let plain = |value: &String| !value.starts_with("--");
        Ok(match (name, rest) {
            ("list", []) => Command::Method("plugin.list", json!({})),
            ("install", _) => {
                let (mut source, mut reference, mut id, mut enable, mut optional) =
                    (None, None, None, true, None);
                let mut args = rest.iter();
                while let Some(arg) = args.next() {
                    match arg.as_str() {
                        "--ref" => reference = Some(args.next().ok_or(malformed)?),
                        "--id" => id = Some(args.next().ok_or(malformed)?),
                        "--optional" => optional = Some(args.next().ok_or(malformed)?),
                        "--no-enable" => enable = false,
                        _ if !plain(arg) || source.is_some() => return Err(malformed),
                        _ => source = Some(arg),
                    }
                }
                let source = match (source, optional) {
                    (Some(_), Some(_)) | (None, None) => return Err(malformed),
                    (Some(source), None) => {
                        if source.contains("://") {
                            match reference {
                                Some(reference) => json!({"git": source, "ref": reference}),
                                None => json!({"git": source}),
                            }
                        } else if reference.is_some() {
                            return Err(malformed);
                        } else {
                            json!({"path": PathBuf::from(cwd).join(source)})
                        }
                    }
                    (None, Some(optional)) => {
                        if reference.is_some() {
                            return Err(malformed);
                        }
                        json!({"optional": optional})
                    }
                };
                let mut params = json!({"source": source, "enable": enable});
                if let Some(id) = id {
                    params["id"] = json!(id);
                }
                Command::Method("plugin.install", params)
            }
            ("enable", [name]) if plain(name) => {
                Command::Method("plugin.enable", json!({"name": name}))
            }
            ("enable", [name, flag, used]) if plain(name) && flag == "--use" => {
                Command::Method("plugin.enable", json!({"name": name, "use": used}))
            }
            ("disable", [name]) if plain(name) => {
                Command::Method("plugin.disable", json!({"name": name}))
            }
            ("reload", [name]) if plain(name) => {
                Command::Method("plugin.reload", json!({"name": name}))
            }
            ("update", [id]) if plain(id) => Command::Method("plugin.update", json!({"id": id})),
            ("remove", [id]) if plain(id) => Command::Method("plugin.remove", json!({"id": id})),
            ("config", [name]) => Command::Config {
                name: name.clone(),
                set: None,
            },
            ("config", [name, set, key, value]) if set == "set" => Command::Config {
                name: name.clone(),
                set: Some((
                    key.clone(),
                    serde_json::from_str(value).unwrap_or_else(|_| json!(value)),
                )),
            },
            ("help", []) => Command::Help(None),
            ("help", [command]) => Command::Help(Some(command.clone())),
            _ => return Err(malformed),
        })
    }

    fn read_only(&self) -> bool {
        matches!(self, Command::Method("plugin.list", _) | Command::Help(_))
    }
}

#[derive(serde::Deserialize)]
struct Input {
    command: String,
}

struct Plugin {
    operations: PluginOperations,
    cwd: String,
}

impl Plugin {
    fn command(&self, call: &ToolCall) -> Result<Command, Malformed> {
        let Input { command } = serde_json::from_value(Value::Object(call.input.clone()))
            .map_err(|_| Malformed::Unknown)?;
        Command::parse(&command, &self.cwd)
    }
}

impl ToolHandler for Plugin {
    fn risk(&self, call: &ToolCall) -> Option<&'static str> {
        match self.command(call) {
            Ok(command) if !command.read_only() => None,
            _ => Some("read_filesystem"),
        }
    }

    fn execute(
        &self,
        call: ToolCall,
        _: ToolExecutionContext,
        cancel: CancellationToken,
    ) -> HostFuture<'_, ToolResult> {
        Box::pin(async move {
            let command = match self.command(&call) {
                Ok(command) => command,
                Err(Malformed::Usage(name)) => {
                    return Ok(ToolResult::error(usage(name).expect("a known command")));
                }
                Err(Malformed::Unknown) => return Ok(ToolResult::error(commands())),
            };
            let reply = match command {
                Command::Method(method, params) => self
                    .operations
                    .call(method, params, &cancel)
                    .await
                    .map_err(|error| error.to_string()),
                Command::Config { name, set } => self.operations.config(&name, set, &cancel).await,
                Command::Help(None) => return Ok(ToolResult::text(commands())),
                Command::Help(Some(name)) => {
                    return Ok(match usage(&name) {
                        Some(usage) => ToolResult::text(usage),
                        None => ToolResult::error(commands()),
                    });
                }
            };
            Ok(match reply {
                Ok(mut reply) => {
                    super::management::without_reasons(&mut reply);
                    ToolResult::text(reply.to_string())
                }
                Err(error) => ToolResult::error(error),
            })
        })
    }
}

impl DynPlugin for PluginTools {
    fn name(&self) -> &str {
        "PluginTools"
    }
    fn injects(&self) -> Vec<TypeKey> {
        vec![self.tools.erase(), self.config.erase()]
    }
    fn apply<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, rutis::Result<Effect>> {
        Box::pin(async move {
            let registry = ctx.require_at(&self.tools)?;
            let config = Arc::new(
                ctx.require_at(&self.config)?
                    .describe()
                    .map_err(|error| {
                        rutis::Error::msg(format!("Session description unavailable: {error}"))
                    })?
                    .config,
            );
            let mut definition = definition(
                "plugin",
                &format!("Manage Dim plugins. {}", commands()),
                json!({"type": "object", "required": ["command"], "additionalProperties": false,
                    "properties": {"command": {"type": "string", "description": "A plugin command, such as `list` or `help install`"}}}),
            );
            definition.source = ToolSource::Extension;
            definition.risk = Some("persistent_configuration".into());
            ToolRegistry::register_contribution(
                &registry,
                ctx,
                ToolContribution {
                    definition,
                    handler: Arc::new(Plugin {
                        operations: self.operations.clone(),
                        cwd: config.cwd.clone(),
                    }),
                },
            )?;
            Ok(Effect::Done)
        })
    }
}
