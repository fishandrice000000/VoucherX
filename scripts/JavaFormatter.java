import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import javax.xml.parsers.DocumentBuilderFactory;
import org.eclipse.jdt.core.formatter.CodeFormatter;
import org.eclipse.jdt.internal.formatter.DefaultCodeFormatter;
import org.eclipse.jface.text.Document;

/**
 * 读取项目的 Eclipse Formatter 配置，使用 VS Code Java 扩展内置的 JDT 按 Java 21 语法格式化指定文件。
 * 检查模式报告排版差异，写入模式将格式化结果写回源文件。
 */
public class JavaFormatter {
    /**
     * 加载共享格式化配置，逐个生成 Java 源文件的排版结果。检查模式发现差异时以状态码 1 退出，写入模式将变更写回对应文件。
     *
     * @param args 依次为配置文件路径、检查模式开关和需要处理的 Java 文件路径
     * @throws Exception 配置解析失败、JDT 无法生成格式化结果，或源文件读写失败
     */
    public static void main(String[] args) throws Exception {
        // 读取编辑器和命令行共用的设置，再指定 JDT 解析源码使用的 Java 版本。
        var xml = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(args[0]);
        var nodes = xml.getElementsByTagName("setting");
        var settings = new HashMap<String, String>();
        for (int i = 0; i < nodes.getLength(); i++) {
            var attributes = nodes.item(i).getAttributes();
            settings.put(attributes.getNamedItem("id").getNodeValue(), attributes.getNamedItem("value").getNodeValue());
        }
        settings.put("org.eclipse.jdt.core.compiler.source", "21");
        settings.put("org.eclipse.jdt.core.compiler.compliance", "21");
        settings.put("org.eclipse.jdt.core.compiler.codegen.targetPlatform", "21");
        boolean check = Boolean.parseBoolean(args[1]);
        boolean changed = false;
        for (int i = 2; i < args.length; i++) {
            Path path = Path.of(args[i]);
            String source = Files.readString(path);
            var formatter = new DefaultCodeFormatter(settings);
            // 从共享配置读取注释排版规则。JDT 用 null 表示无法生成格式化结果。
            var edits = formatter.format(CodeFormatter.K_COMPILATION_UNIT | CodeFormatter.F_INCLUDE_COMMENTS,
                    source, 0, source.length(), 0, "\n");
            if (edits == null) {
                throw new IllegalArgumentException("Cannot format Java source: " + path);
            }
            var document = new Document(source);
            edits.apply(document);
            if (!source.equals(document.get())) {
                changed = true;
                System.out.println((check ? "Needs formatting: " : "Formatted: ") + path);
                if (!check) {
                    Files.writeString(path, document.get());
                }
            }
        }
        if (check && changed) {
            System.exit(1);
        }
    }
}
