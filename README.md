# Beer Factory — Advanced Software Architecture and Analysis

- [Introduction](#introduction)
  - [.github](#github)
    - [CI/CD Workflow](#cicd-workflow)
    - [Hand in Workflow](#hand-in-workflow)
  - [.vscode](#vscode)
  - [Report](#report)
  - [Src](#src)
- [Compiling Latex](#compiling-latex)
  - [Option 1: LaTeX Workshop + TeX Live](#option-1-latex-workshop--tex-live)
    - [Extension](#extension)
    - [Link to download TeX Live](#link-to-download-tex-live)
  - [Option 2: Trigger Task on Save + Docker](#option-2-trigger-task-on-save--docker)
    - [Compilation of latex on save](#compilation-of-latex-on-save)
  - [Option 3: Overleaf](#option-3-overleaf)
- [Recommended VSCode Extension](#recommended-vscode-extension)

## Introduction
This repository contains the Beer Factory project for the Advanced Software Architecture and Analysis course, Group 04. The implementation is in `src/`, the group report in `report/`, and the CI/CD and hand-in automation in `.github/`.

Below is the repository structure:

<pre>
.
├── .github/
│   ├── smoke-test/
│   └── workflows/
│       ├── cicd.yml
│       └── handin.yml
├── .vscode/
│   ├── settings.json
│   └── tasks.json
├── images/
├── report/
│   ├── GroupTemplate/
│   └── ReflectionsTemplate/
├── src/
│   ├── beer_factory/
│   └── docs/
└── .gitignore
</pre>

## .github
This folder contains the GitHub Actions workflows for CI/CD and for generating the final submission artifacts.

### CI/CD Workflow
The CI/CD workflow ([.github/workflows/cicd.yml](.github/workflows/cicd.yml)) builds, tests and deploys the beer factory in `src/beer_factory`. It runs six jobs:

![cicdworkflow](images/cicdworkflow.png)

| Job | What it does | Can fail the pipeline? |
| --- | --- | --- |
| **Clone repository** | Checks out the commit and uploads it as an artifact, so every job works on the same files. | Yes |
| **Code analysis** | Runs cppcheck on the C code, shellcheck on `deploy/scripts`, and kubeconform on the rendered Kubernetes manifests. Findings appear as warnings on the run's summary page. | No |
| **Build application** | Compiles the six machine controllers and the backend jar, and uploads them as `build-artifact`. | Yes |
| **Test application** | Runs every unit test: the shared C libraries, all machine controllers and the backend's `mvn test`. No brokers are needed. | Yes |
| **Build and push image** | Builds the seven Docker images in parallel. Each Dockerfile runs its component's tests again before compiling. | Yes |
| **Deploy application** | Smoke test: deploys the images to a throwaway Kubernetes cluster and checks that a 2-batch production run completes. | Yes |

#### When it runs

| Event | Jobs that run | Images pushed |
| --- | --- | --- |
| Pull request into `master` | The first five; no deployment | None, only built |
| Push to `master` (e.g. a merged pull request) | All six | `:<commit SHA>` and `:latest` |
| **Run workflow** button in the Actions tab | All six | `:<commit SHA>` |

Images are published as `ghcr.io/shallowboii/beer-factory-<component>`, for example `beer-factory-fermentation-maturation`, and are listed under the repository's **Packages**.

#### Reading the results
Open the **Actions** tab on GitHub, or the GitHub Actions sidebar in VS Code. Select **CI/CD Workflow**, then the run, then the job. For a failed job, the failing step's log has the details. Code analysis warnings are listed under **Annotations** on the run's summary page.

#### How the smoke test works
It follows the same steps as the minikube setup in [src/beer_factory/deploy/README.md](src/beer_factory/deploy/README.md), inside the CI machine:

1. [kind](https://kind.sigs.k8s.io/) starts a single-node Kubernetes cluster.
2. The seven images built from this commit are pulled from GitHub Packages, renamed to the `docker.io/beer-factory/<name>:dev` names the manifests expect, and loaded into the cluster.
3. `kubectl apply -k .github/smoke-test` deploys `src/beer_factory/deploy` unchanged, except that the scheduler produces 2 batches instead of 48. See [.github/smoke-test/kustomization.yaml](.github/smoke-test/kustomization.yaml).
4. The job waits up to 25 minutes for the backend Pod to reach `Succeeded`. The scheduler exits successfully only when every batch has finished. Fermentation alone takes 336 simulated hours, which is about 6 real minutes.

If the wait times out, the last step prints the Pod list and the scheduler's log.

#### Running the same checks locally
The unit tests run on Linux or WSL with `librdkafka-dev`, Java 17 and Maven installed. From `src/beer_factory`:

```sh
make -C machine_commons test
make -C machine_commons/machine_kafka test
make -C machine_commons/machine_mqtt test
make -C mashing test        # and the same for lautering, boiling, whirlpooling, filtering
make -C fermentation_maturation test-reuse
mvn -f backend/pom.xml test
```

To run the smoke test on minikube, build and load the images as described in the deployment README. Then, from the repository root, run `kubectl apply -k .github/smoke-test` instead of `kubectl apply -k deploy`.

#### Changing the workflow
- **Adding a component:** add it to the loops in *Build application* and *Test application*, the `matrix` in *Build and push image*, and the image list in *Deploy application*.
- **Changing the smoke test's batch count:** edit `value` in [.github/smoke-test/kustomization.yaml](.github/smoke-test/kustomization.yaml).

### Hand in Workflow
The hand-in workflow compiles the group report and packages it with the repository and the latest CI/CD build:

- **compile-report**: Compiles `report/GroupTemplate/main.tex` and uploads the result as the `GroupReport-pdf` artifact.
- **upload-handin**: Downloads the latest successful `build-artifact` from the CI/CD workflow on `master`, combines it with the repository and the report, and uploads the hand-in ZIP. The report is included as `reportGroup04.pdf`.

Download the ZIP from **Actions → Handin workflow → the run → Artifacts**.

### Report
This directory contains the LaTeX sources for the group report (`GroupTemplate`) and the reflections document (`ReflectionsTemplate`). The hand-in workflow compiles the group report only.

The directory `latexUtils` contains scripts for compiling LaTeX locally using Docker. You do not need to change anything in these files, but you are welcome to do so if you want to.

### Src
This folder contains all source code. Each component's Dockerfile lives in its own folder, `src/beer_factory/<component>/Dockerfile`, and is built with `src/beer_factory` as the build context.

## Compiling Latex
You can compile the LaTeX source files to PDF locally. Multiple options are available; choose the one you prefer.

### Option 1: LaTeX Workshop Extension + TeX Live
For this option, you'll need the VSCode extension called LaTeX Workshop and the LaTeX Distribution named TeX Live.

While TeX Live does require 6GB! of space, it is a comprehensive collection of nearly all LaTeX packages, it is very user-friendly when paired with LaTeX Workshop.

#### Extension

![LaTeX Workshop Extension](images/workshop.png)

#### Link to download TeX Live
[TeX Live Official Download](https://www.tug.org/texlive/)

### Option 2: Trigger Task on Save Extension + Docker
This option requires Docker to be installed and running.

Here's how it works:

Inside the `report` directory, there's a docker-compose-latex.yml file.

- This docker-compose file will create bind volumes for the `GroupTemplate` and `ReflectionsTemplate` folders.
- A docker container will start, compile the latex source files, and then exit. The initial process might be a little time-consuming as it needs to create the image. However, afterwards compilations are faster.

To manually run the docker-compose-latex.yml and compile both latex documents, use the command:

- ```docker compose -f report/docker-compose-latex.yml up```

To only compile a specific latex document i.e `GroupReport` or `Reflections` use these commands:

- ```docker compose -f report/docker-compose-latex.yml run latex reflection```
- ```docker compose -f report/docker-compose-latex.yml run latex groupreport```

#### Trigger Task on Save Extension
If you're using VSCode, you can set up your latex files to compile upon saving.
For this, download the `Trigger Task on Save` extension.

![Trigger Task on Save Extension](images/triggerTaskOnSave.png)

This extension will trigger tasks defined in `.vscode/tasks.json` every time you save a `.tex` file.
The task will execute the `docker compose -f report/docker-compose-latex.yml run latex` command with a parameter, depending on the .tex file you are working on.

### Option 3: Overleaf
You are free to import the LaTeX source files into Overleaf.
- If you use this method, export the source files from Overleaf when you are done and place them in `report/GroupTemplate`.
- The hand-in workflow compiles the group report from `report/GroupTemplate/main.tex`.

## Recommended VSCode Extension

### GitHub Actions

- GitHub workflow documentation
- Auto completion
- Overview of workflow runs directly from VSCode

![Alt text](images/githubactions.png)
