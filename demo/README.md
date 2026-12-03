# Isolierte Import-Demo

Die Demo startet eine leere PostGIS-Testdatenbank und den Importer in einem
eigenen Docker-Compose-Projekt. Sie erzeugt zwei synthetische Gemeindezeilen und
zwei synthetische WFS-Flächen, importiert sie und wiederholt beide Importe. Das
Ergebnis prüft Werte, WFS-Geometrien, unveränderte Wiederholung und einen fremden
Testwert. Ein kurzlebiger WFS-Testdienst läuft nur innerhalb des Importcontainers.

Die Demo zeigt begrenzte Regional-CSV- und WFS-Importe. Sie enthält keine
Kundendaten und belegt weder den vollständigen INKAR- oder WFS-Import noch die
Integration in den bestehenden MOSIDI-Datenbestand. Die Testdatenbank liegt nur im Speicher,
veröffentlicht keinen Host-Port und wird beim Stoppen verworfen. Ihre
passwortlose Verbindung ist ausschließlich für diese isolierte Demo bestimmt.
Für beide Dienste sind jeweils höchstens ein CPU-Kern und 128 Prozesse
konfiguriert; die Speichergrenzen liegen bei 768 MiB für die Datenbank und
512 MiB für den Importer. Der Importer läuft ohne zusätzliche Linux-Capabilities.

Am 27. November 2026 wurde der Ablauf mit Docker Engine 29.3.1 und Compose
5.1.1 auf Linux erfolgreich ausgeführt. Die Prüfung bestätigte die interne
Netzwerkverbindung, die konfigurierten Ressourcengrenzen und leere Host-Portbindungen.
Am 1. Dezember wurde die aktualisierte Demo zusätzlich gegen eine eigens
erzeugte lokale PostgreSQL-/PostGIS-Testdatenbank auf HOME ausgeführt. Die
geprüften Zähler zeigten jeweils zwei Ergänzungen im Erstlauf und keine
Änderungen in der Wiederholung; ein fremder Testwert blieb erhalten. Diese
lokale Probe verwendete kein Docker und ersetzte keinen Test im Kundenziel.

Voraussetzungen sind Docker Engine mit Compose und ausreichend freier
Arbeitsspeicher und Plattenplatz. Das erste Build lädt die benötigten Images
und Softwarepakete. Im Wurzelverzeichnis dieses Projekts ausführen:

```sh
export COMPOSE_PROJECT_NAME="mosidi-demo-$(date +%Y%m%d%H%M%S)"
docker compose -f demo/compose.yaml up --build --abort-on-container-exit --exit-code-from demo
docker compose -f demo/compose.yaml down
```

Der Projektname soll für diesen Lauf eindeutig sein. Bei Erfolg erscheint
`DEMO ERFOLGREICH`. Zuvor zeigt die Demo die geprüften Änderungszähler für
CSV-Werte, WFS-Flächen und WFS-Werte getrennt nach Erstlauf und Wiederholung.
Die ausführlichen JSON-Berichte sind nur während des Demolaufs vorhanden.
Ein Fehler liefert einen von null verschiedenen Exitcode.
Der zweite Befehl entfernt nur die Ressourcen des gewählten Compose-Projekts.
Ein vorhandenes MOSIDI-Compose-Projekt oder dessen Datenbank wird nicht geändert.
