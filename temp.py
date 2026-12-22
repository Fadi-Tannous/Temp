# `ramm-brms-infra` Repository Documentation

## Overview

`ramm-brms-infra` is a private Terraform infrastructure repository that deploys the **RAMM BRMS KIE 10.0** stack on AWS using managed **ECS Fargate** services. The implementation is based on the Apache KIE Drools documentation (`https://kie.apache.org/docs/10.2.x/drools`) and aims to provide a production-ready, secure, and scalable deployment.

* **Repository:** `ramm-brms-infra` (Private)
* **Default Branch:** `main` (3 branches, 0 tags, 105 commits)
* **APM Identifier:** `APM0005651`
* **Latest Visible Commit:** `1686b2b` — `[CDOAIML-9963] - BRMS KIE1.0 ECS Cluster & Services`

---

## Repository Structure

```text
ramm-brms-infra/
├── .github/
│   └── workflows/          # Synthesized CI/CD workflows (PRUPATH SYNTH-0.5.1)
├── services/               # Service source/configuration assets (contents not shown)
├── terraform/
│   ├── environments/       # Environment-specific tfvars/configs (contents not shown)
│   ├── backend.tf          # Remote Terraform state backend configuration
│   ├── foundation.tf       # ECS cluster & shared foundation module
│   ├── main.tf             # AWS provider configuration, tagging, and ECR auth data source
│   ├── services.tf         # Load balancer target groups, listeners, SG rules, and ECS services (250 lines)
│   ├── variables.tf        # Input variable definitions (contents not shown)
│   └── versions.tf         # Terraform & provider version constraints (contents not shown)
└── README.md               # Module overview, usage, and resource allocations
```

---

## Architecture

The stack follows a two-layer pattern: a shared **ECS Foundation** module providing the cluster, Application Load Balancer (ALB), log group, security group, and IAM roles, and individual **ECS Fargate Service** modules attached to that foundation.

```text
Prudential Internal Networks
(10.0.0.0/8 | 48.0.0.0/8 | 161.151.0.0/16)
                │
                ▼
┌───────────────────────────────────────────┐
│   Foundation Application Load Balancer    │
│   TLS Policy: TLS13-1-2-2021-06           │
│                                           │
│   ├── HTTPS :21345 ──► Extended Services  │
│   │                    TG (HTTP :21345)   │
│   │                    Health: /ping      │
│   │                                       │
│   └── HTTPS :8080  ──► CORS Proxy         │
│                        TG (HTTP :8080)    │
│                        Health: /ping      │
└───────────────────────────────────────────┘
                │
                ▼
┌───────────────────────────────────────────┐
│      ECS Cluster (module.ecs_foundation)  │
│      Namespace: ramm-brms                 │
│                                           │
│   • KIE Extended Services (1 vCPU / 2 GB) │
│   • KIE CORS Proxy        (1 vCPU / 2 GB) │
│   • KIE Sandbox Webapp    (1 vCPU / 2 GB) │
└───────────────────────────────────────────┘
```

---

## Terraform Configuration Reference

### 1. Remote State Backend (`terraform/backend.tf`)
State is stored remotely in Prudential's Artifactory Terraform backend with workspace prefix isolation.

* **Backend Type:** `remote`
* **Hostname:** `us-artifactory.prudential.com`
* **Organization:** `pru-terraform-backend-local`
* **Workspace Prefix:** `APM0005651-RAMM-BRMS-INFRA!`

### 2. AWS Provider & Tagging (`terraform/main.tf`)
The AWS provider restricts deployment to a single allowed account ID and applies standard CMDB and workspace tags to all managed resources.

* **Region:** `var.AWS_REGION`
* **Allowed Account IDs:** `[var.AWS_ACCOUNT_ID]`
* **Default Tags:**
  * `cmdb:businessapp:number`: `var.apm_number`
  * `tf_workspace`: `terraform.workspace`
* **Ignored Tags** (managed externally by CMDB/cloud governance automation):
  * `awsAppliction`, `cmdb:DataClassification`, `cmdb:RSMs`, `cmdb:sync-status`, `cmdb:AppName`, `cmdb:CostCenter`, `cmdb:aws:alias`, `cmdb:authorized`, `cmdb:prucloud-owned`
* **Data Sources:** `data "aws_ecr_authorization_token" "token" {}`

### 3. Foundation Module (`terraform/foundation.tf`)
Provisions the shared ECS cluster, load balancer, IAM task roles, CloudWatch log group, and base security group.

| Parameter | Value |
| :--- | :--- |
| **Module Source** | `us-artifactory.prudential.com/pru-terraform-module-local__terraform-prudential-modules/ecs-foundation/aws` |
| **Version** | `1.0.22` |
| **Namespace** | `ramm-brms` |
| **Tier** | `var.tier` |
| **Certificate** | `var.certificate_arn` |

### 4. Services & Networking (`terraform/services.tf`)
Configures VPC lookup via CloudFormation export `gt-vpc-v3`, derives `log_group_name` by parsing `module.ecs_foundation.log_group`, and defines target groups, HTTPS listeners, security group ingress rules, and Fargate services.

#### Default Container Resource Allocations (from `README.md`)
| Container | CPU | Memory |
| :--- | :--- | :--- |
| **KIE Sandbox Webapp** | 1 CPU | 2 GiB |
| **KIE Extended Services** | 1 CPU | 2 GiB |
| **KIE CORS Proxy** | 1 CPU | 2 GiB |

#### KIE Extended Services (Lines 10–92)
* **Target Group:** `ramm-brms-kie-es-tg` (HTTP port `21345`, `target_type = "ip"`)
* **Health Check:** `GET /ping` on `traffic-port` (`healthy_threshold = 2`, `unhealthy_threshold = 3`)
* **ALB Listener:** HTTPS port `21345` using `ELBSecurityPolicy-TLS13-1-2-2021-06` and `var.certificate_arn`
* **Security Group Ingress (TCP `21345`):**
  * `allow_extended_services_10`: `10.0.0.0/8`
  * `allow_extended_services_48`: `48.0.0.0/8`
  * `allow_extended_services_161`: `161.151.0.0/16`
* **ECS Fargate Module:** `module "extended_services_service"` (`ecs-fargate-service/aws` v`1.4.0`)
  * **Project Name:** `${var.project_name}-extended-services`
  * **Image:** `${var.AWS_ACCOUNT_ID}.dkr.ecr.${var.AWS_REGION}.amazonaws.com/apm0005651-docker-local/ramm-brms-infra/ramm-brms-kie-extended-services:latest`
  * **Sizing:** `cpu = 1024`, `memory = 2048`
  * **Autoscaling:** Enabled (`min_containers = 1`, `max_containers = 1`)
  * **Dependencies:** `module.ecs_foundation`

#### KIE CORS Proxy (Lines 94–138+)
* **Target Group:** `ramm-brms-kie-cors-proxy-tg` (HTTP port `8080`, `target_type = "ip"`)
* **Health Check:** `GET /ping` on `traffic-port` (`healthy_threshold = 2`, `unhealthy_threshold = 3`)
* **ALB Listener:** HTTPS port `8080` using `ELBSecurityPolicy-TLS13-1-2-2021-06` and `var.certificate_arn`
* **Security Group Ingress (TCP `8080`):**
  * `allow_cors_proxy_10`: `10.0.0.0/8`
  * `allow_cors_proxy_48`: `48.0.0.0/8`
  * *(Lines 139–250 of `services.tf` were not included in the screenshots; they likely contain the remaining ingress rule, the CORS Proxy Fargate service module, and the KIE Sandbox Webapp configuration.)*

---

## Deployment & Usage

### Known Environments
| Name | AWS Account |
| :--- | :--- |
| `dev` | `066` |

### Standard Workflow
From the `terraform/` directory:

```bash
# 1. Initialize Terraform backend and download modules/providers
terraform init

# 2. Apply the full infrastructure stack
terraform apply
```

---

## Notable Observations & Maintenance Items

* **Typo in `ignore_tags` (`terraform/main.tf`):** Line 13 ignores `"awsAppliction"` instead of `"awsApplication"`, which may prevent Terraform from ignoring the actual AWS Application tag.
* **Documentation Mismatch (`README.md`):** The *Resource Configuration* section references **AWS EKS Fargate**, whereas the repository actually deploys **AWS ECS Fargate**.
* **Mutable Image Tag (`terraform/services.tf`):** `extended_services_service` references the `:latest` ECR image tag; pinning immutable version tags or digests is recommended for reproducible deployments and rollbacks.
* **Incomplete Visibility:** The contents of `.github/workflows/`, `services/`, `terraform/environments/`, `terraform/variables.tf`, `terraform/versions.tf`, and lines 139–250 of `terraform/services.tf` were not shown in the provided screenshots. Share those files if you want them documented in detail as well.
