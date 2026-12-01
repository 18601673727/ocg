import type { ProjectCommand } from "../runtime/api-client";

export type CommandDraft = {
  id: string;
  name: string;
  argvText: string;
  owner?: "user" | "decision";
  status?: "allowed" | "review" | "blocked";
  proposalJob?: string | null;
};

export function nextCommandDraftId(seen: readonly { id: string }[]): string {
  let candidate = seen.length + 1;
  const taken = new Set(seen.map((draft) => draft.id));
  while (taken.has(`command-${candidate}`)) candidate++;
  return `command-${candidate}`;
}

// A physical line is one argument. Escape line endings before they enter the textarea.
export function formatCommandArgv(argv: readonly string[]): string {
  return argv
    .map((arg) => arg.replaceAll("\\", "\\\\").replaceAll("\r", "\\r").replaceAll("\n", "\\n"))
    .join("\n");
}

export function toCommandDrafts(
  commands: readonly {
    name: string;
    argv: readonly string[];
    owner?: "user" | "decision";
    status?: "allowed" | "review" | "blocked";
    proposal_job?: string | null;
  }[],
): CommandDraft[] {
  return commands.map((cmd, index) => ({
    id: `command-${index + 1}`,
    name: cmd.name,
    argvText: formatCommandArgv(cmd.argv),
    owner: cmd.owner ?? "user",
    status: cmd.status ?? "allowed",
    proposalJob: cmd.proposal_job,
  }));
}

export function toProjectCommands(commands: readonly CommandDraft[]): ProjectCommand[] {
  return commands.map((cmd) => ({
    name: cmd.name.trim(),
    owner: cmd.owner ?? "user",
    status: cmd.status ?? "allowed",
    argv: cmd.argvText
      .split("\n")
      .filter((line) => line.length > 0)
      .map((line) =>
        line.replace(/\\([\\rn])/g, (_, escaped: string) =>
          escaped === "r" ? "\r" : escaped === "n" ? "\n" : "\\",
        ),
      ),
  }));
}
