using System.Globalization;
using System.IO.Compression;
using System.Xml;
using System.Xml.Linq;

namespace SmsGateway.Infrastructure;

/// <summary>Reads only the first worksheet's text column named "mobile" from a bounded .xlsx file.</summary>
public static class XlsxMobileNumberReader
{
    private static readonly XNamespace Main = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
    private static readonly XNamespace Relationships = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
    private static readonly XNamespace PackageRelationships = "http://schemas.openxmlformats.org/package/2006/relationships";
    private const long MaximumCompressedBytes = 2 * 1024 * 1024;
    private const long MaximumExpandedBytes = 8 * 1024 * 1024;

    public static IReadOnlyList<string> ReadFirst(string path, int count)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        using var stream = File.OpenRead(path);
        return ReadFirst(stream, count);
    }

    public static IReadOnlyList<string> ReadFirst(Stream source, int count)
    {
        ArgumentNullException.ThrowIfNull(source);
        if (count is < 1 or > 10) throw new ArgumentOutOfRangeException(nameof(count), "Test Lab workbook imports are limited to 10 recipients.");
        if (source.CanSeek && source.Length > MaximumCompressedBytes)
            throw new InvalidDataException("Workbook exceeds the 2 MiB limit.");

        using var archive = new ZipArchive(source, ZipArchiveMode.Read, leaveOpen: true);
        if (archive.Entries.Count is < 1 or > 100 || archive.Entries.Any(e => UnsafeEntry(e.FullName))
            || archive.Entries.Sum(e => e.Length) > MaximumExpandedBytes)
            throw new InvalidDataException("Workbook archive is outside the allowed size or entry limits.");

        var workbook = ReadXml(archive, "xl/workbook.xml");
        var relationships = ReadXml(archive, "xl/_rels/workbook.xml.rels");
        var firstSheet = workbook.Root?.Element(Main + "sheets")?.Elements(Main + "sheet").FirstOrDefault()
            ?? throw new InvalidDataException("Workbook has no worksheet.");
        var relationshipId = (string?)firstSheet.Attribute(Relationships + "id");
        var target = relationships.Root?.Elements(PackageRelationships + "Relationship")
            .FirstOrDefault(e => (string?)e.Attribute("Id") == relationshipId)?.Attribute("Target")?.Value;
        if (string.IsNullOrWhiteSpace(target) || target.StartsWith('/') || target.Contains("..", StringComparison.Ordinal))
            throw new InvalidDataException("Workbook worksheet reference is invalid.");
        var sheetPath = target.StartsWith("xl/", StringComparison.Ordinal) ? target : "xl/" + target.TrimStart('/');
        var sheet = ReadXml(archive, sheetPath);
        var shared = archive.GetEntry("xl/sharedStrings.xml") is null ? [] : ReadSharedStrings(archive);
        var rows = sheet.Root?.Element(Main + "sheetData")?.Elements(Main + "row")
            ?? throw new InvalidDataException("Worksheet data is missing.");

        var mobileColumn = -1;
        var selected = new List<string>(count);
        var rowIndex = 0;
        foreach (var row in rows)
        {
            rowIndex++;
            var cells = row.Elements(Main + "c").ToArray();
            if (rowIndex == 1)
            {
                foreach (var cell in cells)
                {
                    var value = CellText(cell, shared);
                    if (string.Equals(value?.Trim(), "mobile", StringComparison.OrdinalIgnoreCase))
                        mobileColumn = ColumnNumber((string?)cell.Attribute("r") ?? "");
                }
                if (mobileColumn < 0) throw new InvalidDataException("First worksheet must contain a text header named mobile.");
                continue;
            }
            if (mobileColumn < 0) throw new InvalidDataException("Worksheet header row is invalid.");
            var cellValue = cells.FirstOrDefault(c => ColumnNumber((string?)c.Attribute("r") ?? "") == mobileColumn);
            if (cellValue is null) continue;
            var raw = CellText(cellValue, shared);
            if (string.IsNullOrWhiteSpace(raw)) continue;
            if (cellValue.Element(Main + "f") is not null)
                throw new InvalidDataException("Formula cells are not allowed in the mobile column.");
            selected.Add(NormalizeMobile(raw));
            if (selected.Count == count) break;
        }
        if (selected.Count != count)
            throw new InvalidDataException($"Workbook contains only {selected.Count} usable mobile rows; {count} are required.");
        return selected;
    }

    private static IReadOnlyList<string> ReadSharedStrings(ZipArchive archive)
    {
        var document = ReadXml(archive, "xl/sharedStrings.xml");
        return document.Root?.Elements(Main + "si")
            .Select(si => string.Concat(si.Descendants(Main + "t").Select(t => t.Value))).ToArray()
            ?? throw new InvalidDataException("Workbook shared strings are malformed.");
    }

    private static XDocument ReadXml(ZipArchive archive, string entryName)
    {
        var entry = archive.GetEntry(entryName) ?? throw new InvalidDataException("Required workbook component is missing.");
        if (entry.Length > MaximumExpandedBytes) throw new InvalidDataException("Workbook XML component exceeds the size limit.");
        using var stream = entry.Open();
        using var reader = XmlReader.Create(stream, new XmlReaderSettings
        {
            DtdProcessing = DtdProcessing.Prohibit,
            XmlResolver = null,
            MaxCharactersInDocument = MaximumExpandedBytes,
            MaxCharactersFromEntities = 0
        });
        return XDocument.Load(reader, LoadOptions.None);
    }

    private static string? CellText(XElement cell, IReadOnlyList<string> shared)
    {
        var type = (string?)cell.Attribute("t");
        if (type == "s")
        {
            if (!int.TryParse(cell.Element(Main + "v")?.Value, NumberStyles.None, CultureInfo.InvariantCulture, out var index)
                || index < 0 || index >= shared.Count)
                throw new InvalidDataException("Workbook shared string index is invalid.");
            return shared[index];
        }
        if (type == "inlineStr") return string.Concat(cell.Element(Main + "is")?.Descendants(Main + "t").Select(t => t.Value) ?? []);
        if (type == "str") return cell.Element(Main + "v")?.Value;
        if (type is null && cell.Element(Main + "v") is null) return null;
        if (type is null) throw new InvalidDataException("Mobile values must be stored as text to preserve leading zeroes.");
        throw new InvalidDataException("Unsupported cell type in workbook mobile data.");
    }

    private static int ColumnNumber(string reference)
    {
        var result = 0;
        foreach (var character in reference.TakeWhile(char.IsAsciiLetter))
            result = checked(result * 26 + char.ToUpperInvariant(character) - 'A' + 1);
        return result;
    }

    private static string NormalizeMobile(string value)
    {
        var result = new System.Text.StringBuilder(value.Length);
        foreach (var character in value.Trim())
        {
            if (character is ' ' or '\t' or '\r' or '\n' or '-' or '(' or ')') continue;
            if (character == '+' && result.Length == 0) { result.Append('+'); continue; }
            var digit = char.GetNumericValue(character);
            if (digit is >= 0 and <= 9 && digit == Math.Truncate(digit)) result.Append((char)('0' + (int)digit));
            else throw new InvalidDataException("Workbook contains a non-mobile recipient value.");
        }
        var digits = result.ToString().TrimStart('+');
        if (digits.Length is < 8 or > 15) throw new InvalidDataException("Workbook contains a recipient outside the supported length.");
        return result.ToString();
    }

    private static bool UnsafeEntry(string name) => string.IsNullOrWhiteSpace(name) || name.StartsWith('/')
        || name.Contains("..", StringComparison.Ordinal) || name.Contains('\\');
}
