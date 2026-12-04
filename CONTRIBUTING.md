# Flujo de trabajo

Ramas (Tabla 4.5 de la tesis): `feature/<componente>-<descripción>` → `develop` → `main`.

1. `git fetch origin && git switch -c feature/<componente>-<descripción> --no-track origin/develop`
2. Commits pequeños (Conventional Commits, en inglés) y `git push -u origin HEAD`
3. Antes de integrar: `git fetch origin && git merge origin/develop` en tu rama y resolver conflictos
4. Abrir un Pull Request hacia `develop`: requiere el pipeline aprobado y la revisión del otro autor
5. Al cerrar una iteración con las pruebas funcionales aprobadas: Pull Request de `develop` a `main` y etiqueta de versión (`v1.0.0`)

Nadie hace push directo a `develop` ni a `main`.

Nunca se suben `.env`, `deploy/secrets/` ni claves privadas. Comentarios en español, código y logs en inglés.
