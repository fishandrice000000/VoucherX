package com.bethere.identity;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import com.bethere.identity.DevelopmentCredentials.Credential;
import com.bethere.identity.DevelopmentCredentials.Role;

/** 从单场私有文件装入批量凭据，供实验请求经过相同的摘要认证路径。 */
final class EvaluationCredentials {
    /** 只提供文件读取方法。 */
    private EvaluationCredentials() {
    }

    /**
     * 逐行读取令牌、角色和账号三列，并与原有凭据共用同一摘要索引。
     * @param existing 配置中的身份
     * @param path 本场私有 UTF-8 制表符分隔文件
     * @return 当前试次的全部身份
     * @throws UncheckedIOException 文件不存在或不可读
     * @throws IllegalArgumentException 任一行列数、角色或账号格式不合法
     */
    static List<Credential> load(List<Credential> existing, Path path) {
        var all = new ArrayList<>(existing);
        try (var reader = Files.newBufferedReader(path)) {
            for (String line; (line = reader.readLine()) != null;) {
                var fields = line.split("\\t", -1);
                if (fields.length != 3) {
                    throw new IllegalArgumentException("实验凭据须有三列");
                }
                Role role = Role.valueOf(fields[1]);
                long id = Long.parseLong(fields[2]);
                all.add(new Credential(fields[0], role, role == Role.ORGANIZER ? id : null,
                        role == Role.USER ? id : null));
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("读取本场实验凭据失败", failure);
        }
        return all;
    }
}
