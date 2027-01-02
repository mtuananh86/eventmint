# Releasing EventMint

`scripts/release` publishes a new EventMint version by tagging the current commit and pushing that tag to GitHub.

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

## Try changes before releasing

Set the next version in `gradle.properties` and publish to your local Maven cache:

```bash
./gradlew publishToMavenLocal
```

Temporarily add `mavenLocal()` to the other project's repositories and use that version.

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
