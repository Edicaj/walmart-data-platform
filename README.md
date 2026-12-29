# Plateforme data retail : Postgres, Databricks, dbt, Airflow

Pipeline de données de bout en bout qui transforme les ventes brutes d'une enseigne de distribution en un modèle fiable, testé et prêt pour l'analyse.

![Architecture](docs/architecture.png)

*Source modifiable : [docs/architecture.drawio](docs/architecture.drawio). Données fictives, sans lien avec l'entreprise Walmart.*

## Le problème

Les ventes sont dans une base opérationnelle, faite pour enregistrer des commandes et non pour les analyser. Sans plateforme data, chacun extrait et recalcule ses chiffres de son côté, et l'historique est écrasé à chaque mise à jour.

| Besoin métier | Réponse du projet |
|---|---|
| Un seul chiffre de ventes | Une table de faits réconciliée automatiquement avec la source |
| Analyser par client, produit, magasin ou statut | Un schéma en étoile |
| Savoir ce qui était vrai à une date donnée | Des dimensions historisées (SCD2) |
| Être alerté avant de diffuser un chiffre faux | 32 tests de qualité répartis entre chaque couche |

## Comment ça marche

| Étape | Contenu | Choix technique |
|---|---|---|
| **Bronze** | Copie de la source | Job Databricks déclenché par Airflow |
| **Silver technique** | 6 tables, une par source | dbt incrémental : seules les lignes modifiées sont traitées |
| **Silver métier** | One Big Table, une ligne par article vendu | SQL généré par Jinja à partir d'une liste de métadonnées |
| **Gold** | `fact_orders` et 5 dimensions | Snapshots dbt pour l'historique, table pour les faits |

Airflow enchaîne ces étapes chaque jour. Un test en échec arrête la suite.

**Pourquoi cette stack.** Chaque brique fait une seule chose et peut être remplacée : Databricks stocke et calcule, dbt transforme et teste, Airflow planifie, Docker rend l'ensemble reproductible. Toute la logique est dans du code versionné, donc relisible et auditable.

## Concepts mis en œuvre

| Domaine | Concepts |
|---|---|
| **Architecture** | Médaillon (bronze, silver, gold), ELT sur Lakehouse, Unity Catalog, tables Delta, modern data stack |
| **Modélisation** | Schéma en étoile, historisation SCD type 2, One Big Table, grain de table de faits |
| **Traitement** | Chargement incrémental avec upsert, pipeline piloté par métadonnées, SQL templaté (Jinja), orchestration par DAG |
| **Fiabilité et DevOps** | Tests de qualité de données, [réconciliation source / cible](walmart_project/tests/assert_ventes_reconciliees.sql), fraîcheur des sources, conteneurisation Docker, secrets hors du code |

## Exemple d'usage

Ventes des commandes terminées, par catégorie de produit :

```sql
select p.category, sum(f.line_amount) as ventes
from walmart.gold.fact_orders f
join walmart.gold.dim_orders o
  on o.order_id = f.order_id and o.dbt_valid_to = to_date('9999-12-31')
join walmart.gold.dim_products p
  on p.product_id = f.product_id and p.dbt_valid_to = to_date('9999-12-31')
where o.order_status = 'Completed'
group by p.category
order by ventes desc;
```

Le filtre sur `dbt_valid_to` retient la version courante de chaque dimension.

## Lancer le projet

Prérequis : Docker, un espace Databricks avec un catalogue `walmart`, et un job qui alimente `walmart.bronze`.

```bash
cd airflow
cp .env.example .env        # puis remplir les valeurs
docker compose up -d --build
```

Ouvrir `http://localhost:8080`, puis activer le DAG `orchestrate`.

Pour travailler sur dbt sans Airflow :

```bash
cd walmart_project
uv run --env-file ../airflow/.env dbt build
```

Sous Windows, Smart App Control peut bloquer certaines DLL Python. Dans ce cas, lancer dbt dans le conteneur, Airflow étant démarré :

```bash
cd airflow
docker compose exec -w /opt/airflow/walmart_project airflow-worker dbt build
```

## Structure

```
airflow/            Orchestration : DAG, image Docker, docker-compose
walmart_project/    Projet dbt : modèles, snapshots, tests
databricks/         Définition du pipeline d'ingestion
docs/               Schéma d'architecture
```

## Usage de l'IA

Claude Code, connecté à Supabase par MCP, a servi au chargement initial des données dans Postgres. Claude a aussi été utilisé pour le débogage et la revue du code.

## Limites connues

- La définition du pipeline d'ingestion est dans [databricks/ingest_walmart.yml](databricks/ingest_walmart.yml). La connexion `walmart_conn` et le job qui lance le pipeline sont à créer dans Databricks.
- Le jeu de données est statique : le contrôle de fraîcheur émet un avertissement sans bloquer.
- Les dimensions issues de la One Big Table ne contiennent que les éléments déjà vendus (9 clients sans commande en sont absents).

## Crédit

Projet réalisé à partir du cours d'Ansh Lamba ([dépôt d'origine](https://github.com/anshlambagit/Walmart_Airflow_DBT_Project)). Écarts principaux : source Supabase, grain de la table de faits revu, tests de réconciliation, projet dbt unique partagé entre le local et Airflow, secrets hors du code.
