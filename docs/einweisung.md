# Einweisung – vorbereiteter Ablauf

Diese Datei ist eine Einweisungsvorlage, kein Nachweis einer bereits erfolgten Einweisung. Die isolierten Importtests sind im Prüfbericht dokumentiert; eine Installation und Abnahme im Kundenziel sind dadurch nicht nachgewiesen. Für die Vorführung die verwendete Repository-Version und ein geeignetes Testziel festhalten.

## Lernziele

Die Teilnehmenden sollen nach der Vorführung nachvollziehen können:

- wie Quellen, geprüfte Zwischenstände, WFS-Geometrien und INKAR-Werte zusammenhängen;
- welche Quell-, Schlüssel- und Mappingangaben eine Quelle benötigt;
- was die vorhandenen Berichte über Import, Wiederholung und Fehlerzustände aussagen;
- welche Punkte vor einem Einsatz in der THB-Zielumgebung noch entschieden und geprüft werden müssen.

## Ablauf anhand vorhandener Prüfnachweise

1. Anhand von README und [Betriebsanleitung](betrieb-und-installation.md) den Aufbau, die Quellen, das bestehende MOSIDI-Schema, Arbeitsverzeichnisse, geschützte Zugangskonfiguration und benötigte Ressourcen erläutern.
2. Den manuellen Compose-Start und den erzeugten JSON-Bericht zeigen. Der [Prüfbericht](pruefbericht.md) dokumentiert den gemeinsamen INKAR-/SolarAtlas-Test, den vollständigen Bodenrichtwert-Abruf und den Berliner Zieltabellentest samt ihren Grenzen.
3. Erklären, dass Quellen getrennte Transaktionen verwenden. Bei einem Teilabschluss oder unbekanntem Ergebnis muss der tatsächliche Zielzustand vor einer Wiederholung geprüft werden.
4. Die INKAR-Regel erläutern: unterschiedliche Kürzel werden als getrennte Indikatoren geführt; bei `replace_source_scope: true` ersetzt die neue Quelle den bisherigen INKAR-Bestand. Fehlende Gemeindegeometrien können aus dem dokumentierten BKG-Datensatz ergänzt werden; vorhandene gemeinsame Geometrien bleiben erhalten.
5. Die Zeitplanung und das Hinzufügen einer weiteren Quellenkonfiguration anhand der nachfolgenden Abschnitte zeigen.

Die isolierten Tests beweisen weder einen Import in das Kundensystem noch die dortige Abnahme.

## Manuelle Bedienung und Konfiguration

`README.md` zeigt manuelle Kommandoaufrufe und Berichtoptionen. Die Beispiele enthalten die vereinbarten Datensätze für Bodenrichtwerte Brandenburg, das Energieportal und die GDI Berlin. Weitere Beispieldateien erläutern Quellpfad beziehungsweise WFS-Eigenschaften, Schlüssel- und Attributfelder, Zeit, Granularität, Fehlwerte, Stage- und Berichtspfade. `examples/inkar_bulk.example.json` ist nur eine Parameterillustration und wird nicht als CLI-Konfiguration eingelesen.

Für die Einweisung kann die Struktur einer Beispielquelle nachvollzogen werden: eindeutige `source_id`, stabiler Quellschlüssel, Gebietsschlüssel, Zeit-/Indikatorfelder und eine explizite Zuordnung in das Zielmodell. Beim WFS-Mapping stammen stabile Schlüssel aus ausgewählten Feature-Eigenschaften; nicht auf eine möglicherweise flüchtige Feature-ID vertrauen. Die [Datenmodelldokumentation](datenmodell-und-erweiterung.md) beschreibt die Erweiterung um weitere Quellen.

## Berichte und Wiederholungen

Die vorhandenen Berichte enthalten je Quelle Status und Änderungszähler. Gemeinsame Läufe können Teilabschlüsse ausweisen, weil Quellen getrennte Transaktionen verwenden. Bei Berichts- oder Verbindungsfehlern ist der Datenbankzustand zu prüfen, bevor ein Lauf wiederholt wird. Für die Einweisung einen tatsächlich gesicherten Bericht der jeweiligen Testversion verwenden und seinen Umfang kenntlich machen. Laut Bieterantwort 59 erfüllt der Laufbericht die Historisierungsanforderung.

## Zeitplanung

Die Betriebsanleitung enthält Vorlagen für Cron beziehungsweise einen vorhandenen Scheduler. Zeitpunkte, Zeitzone, Zugangskonfiguration und Rechte legt der Betreiber für die Zielumgebung fest. Das Repository richtet keinen Zeitplan selbst ein.

## Übergabe- und Prüfhinweise

Vor einem produktiven Einsatz sind Konfiguration, tatsächliches Zielschema, Rechte und Netzwerkweg, ausreichende Ressourcen sowie Wiederanlauf und Fehlerbehandlung in der Zielumgebung zu prüfen. Zugangswerte dürfen nicht in Vorführdateien, Bildschirmaufnahmen oder Berichte gelangen. Die vorhandenen Nachweise und Grenzen stehen im [Prüfbericht](pruefbericht.md).

Eine tatsächliche Einweisung ist erst nach Durchführung mit Datum, Teilnehmenden, verwendeter Version, demonstrierten Punkten, offenen Fragen und übergebenen Unterlagen zu protokollieren. Diese Datei selbst ist kein Einweisungs-, Video-, Liefer- oder Abnahmenachweis.

## Grundlage

`docs/betrieb-und-installation.md`, `docs/datenmodell-und-erweiterung.md`, `docs/pruefbericht.md`, Root-`README.md` und die Beispiele unter `examples/`.
