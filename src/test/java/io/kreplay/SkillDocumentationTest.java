package io.kreplay;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;
import picocli.CommandLine.Model.OptionSpec;

/**
 * Keeps the agent skill in step with the program: every command and option must be documented in
 * skill/kreplay/SKILL.md. When this fails, update the skill in the same change (see CLAUDE.md).
 */
class SkillDocumentationTest {
  private static final Path SKILL = Path.of("skill", "kreplay", "SKILL.md");

  @Test
  void skillDocumentsEveryCommandAndOption() throws Exception {
    String skill = Files.readString(SKILL);
    List<String> missing = new ArrayList<>();
    CommandLine root = new CommandLine(new Main());
    root.getSubcommands()
        .forEach(
            (name, command) -> {
              if (name.equals("help")) {
                return;
              }
              if (!skill.contains("`" + name + "`")) {
                missing.add("command " + name);
              }
              for (OptionSpec option : command.getCommandSpec().options()) {
                if (option.usageHelp() || option.versionHelp()) {
                  continue;
                }
                if (!skill.contains("`" + option.longestName() + "`")) {
                  missing.add(name + " " + option.longestName());
                }
              }
            });
    assertThat(missing).as("missing from %s", SKILL).isEmpty();
  }

  @Test
  void skillHasTheFrontMatterAgentsNeed() throws Exception {
    String skill = Files.readString(SKILL);
    assertThat(skill).startsWith("---\nname: kreplay\ndescription: ");
  }
}
