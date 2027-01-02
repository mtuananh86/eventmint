# Releasing EventMint

`scripts/release` publishes a new EventMint version by tagging the current commit and pushing that tag to GitHub. `scripts/publish-local` installs the same version on your machine only. See [Publish locally](#publish-locally).

## How it works

1. Every module uses the single `version` value in `gradle.properties`.
2. `scripts/release` reads that value, creates the tag `v<version>`, and pushes it.
3. The tag starts `.github/workflows/release.yml` in GitHub Actions.
4. The workflow checks that the tag matches `gradle.properties`, runs the tests, publishes all modules to the `maven-repo` branch, and creates a GitHub release.

## Usage

```bash
scripts/release
```

The script takes no arguments. You can run it from any folder inside the repository.

| Variable | Default | Purpose |
|---|---|---|
| `RELEASE_REMOTE` | `origin` | Git remote that receives the tag |

Before tagging, the script checks that:

- the version looks like `1.2.3` or `1.2.3-rc.1`;
- the working tree has no uncommitted or untracked files;
- you are on a branch, and that branch matches the same branch on the remote.

## Examples

### First release

`gradle.properties` already contains `version=0.1.0`.

```bash
git push origin master
scripts/release
```

```text
 * [new tag]         v0.1.0 -> v0.1.0
Pushed v0.1.0. GitHub Actions will now build and publish the release.
```

Follow the build on the [Actions page](https://github.com/mtuananh86/eventmint/actions). When it finishes, the jars appear on the [Releases page](https://github.com/mtuananh86/eventmint/releases).

### Next release

Change the version in `gradle.properties`:

```properties
version=0.2.0
```

Then commit, push, and release:

```bash
git add gradle.properties
git commit -m "chore: release 0.2.0"
git push origin master
scripts/release
```

### Pre-release

Set a pre-release version, then commit, push, and run the script as usual:

```properties
version=0.3.0-rc.1
```

The script creates the tag `v0.3.0-rc.1`.

### Running the script twice

If the version is already released, the script changes nothing and exits successfully:

```text
v0.1.0 is already released. Nothing to do. Bump 'version' in gradle.properties to release again.
```

### Using another remote

```bash
RELEASE_REMOTE=upstream scripts/release
```

## Retry a failed release

If the workflow fails before it publishes, for example because of a failing test:

```bash
# Fix the problem first.
git commit -am "fix: repair failing test"
git push origin master

git tag -d v0.2.0
git push origin :refs/tags/v0.2.0
scripts/release
```

Once a version is published, it can't be replaced. Release a fix under a new version.

## Publish locally

`scripts/publish-local` builds every module and installs it in your local Maven repository, `~/.m2/repository`. Use it to try changes in another project on your machine before releasing. It always uses the current `version` from `gradle.properties`, includes uncommitted changes, and creates no tag.

```bash
scripts/publish-local [--test] [--repo <dir>]
```

| Option | Purpose |
|---|---|
| `--test` | Run the tests before publishing. By default tests are skipped. |
| `--repo <dir>` | Publish to another directory. |
| `-h`, `--help` | Show the usage. |

### Examples

Publish the current code:

```bash
scripts/publish-local
```

```text
Published EventMint 0.1.0 to /home/you/.m2/repository/io/eventmint
```

Run the tests first:

```bash
scripts/publish-local --test
```

Publish to a separate directory:

```bash
scripts/publish-local --repo /tmp/eventmint-repo
```

Running the script again replaces the local build of the same version.

### Use the local build

In the other project's `build.gradle.kts`, put `mavenLocal()` before the other repositories:

```kotlin
repositories {
    mavenLocal {
        content { includeGroup("io.eventmint") }
    }
    mavenCentral()
}

dependencies {
    implementation("io.eventmint:eventmint-cqrs-es:0.1.0")
}
```

If you used `--repo`, replace `mavenLocal` with `maven("/tmp/eventmint-repo")`.

If that project reads the version from `gradle/libs.versions.toml`, set it there:

```toml
[versions]
eventmint = "0.1.0"
```

While `mavenLocal()` comes first, the local build hides a released build with the same version. Remove `mavenLocal()` before committing, because CI can't see your local repository.

### Remove a local build

```bash
rm -rf ~/.m2/repository/io/eventmint
```

## Use a released version

```kotlin
repositories {
    mavenCentral()
    maven("https://raw.githubusercontent.com/mtuananh86/eventmint/maven-repo") {
        content { includeGroup("io.eventmint") }
    }
}

dependencies {
    implementation("io.eventmint:eventmint-cqrs-es:0.1.0")
}
```

## Troubleshooting

| Message | What to do |
|---|---|
| `invalid version` | Use a form like `1.2.3` or `1.2.3-rc.1`. `SNAPSHOT` versions can't be released. |
| `commit or stash your changes before releasing.` | Run `git status` and commit, stash, or remove the listed files. |
| `check out a branch before releasing.` | Run `git switch master`. |
| `branch 'master' is not in sync with 'origin'.` | Run `git pull` or `git push` so both point to the same commit. |
| `local tag v0.2.0 points to another commit.` | Delete the stale local tag with `git tag -d v0.2.0` and run the script again. |
| `cannot reach remote 'origin'` | Check your network and `git remote -v`. |
| `must use the shared version` | Remove the `version` setting from that module's `build.gradle.kts`. |
| `Tag ... does not match version=...` | A tag was created by hand. Delete it and use `scripts/release`. |
| Permission denied pushing `maven-repo` | Allow GitHub Actions to create and push to the `maven-repo` branch. |

## Limits

- Other projects can download releases without a token only while this repository is public.
- Keep the `maven-repo` branch. It holds every published version.
