package com.pochitto.audit.service;

import com.pochitto.audit.model.RequestEvent;
import com.pochitto.audit.model.RequestPayload;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Random;
import java.util.UUID;

public class AuditService {
    private static final Logger logger = LoggerFactory.getLogger(AuditService.class);
    private final Connection dbConnection;
    private final Random random = new Random();

    public AuditService(Connection dbConnection) {
        this.dbConnection = dbConnection;
    }

    public RequestEvent processRequest(RequestEvent event) {
        try {
            logger.info("Processing request: {}", event.getRequestId());

            // 重複チェック
            if (isDuplicateRequest(event)) {
                return createRejectedEvent(event, "DUPLICATE_REQUEST", 
                    "過去7日以内に同じ本をリクエストしています。");
            }

            // お小遣い上限チェック
            if (exceedsBudget(event)) {
                return createRejectedEvent(event, "BUDGET_EXCEEDED", 
                    "今月のお小遣い上限を超過します。");
            }

            // 対象年齢チェック
            if (!isAgeAppropriate(event)) {
                return createRejectedEvent(event, "AGE_INAPPROPRIATE", 
                    "対象年齢に適していません。");
            }

            // 申請理由チェック（ランダム50%）
            if (!isReasonValid()) {
                return createRejectedEvent(event, "REASON_INVALID", 
                    "申請理由が不適切です。");
            }

            return createApprovedEvent(event);

        } catch (Exception e) {
            logger.error("Error processing request: {}", event.getRequestId(), e);
            return createRejectedEvent(event, "PROCESSING_ERROR", 
                "処理中にエラーが発生しました。");
        }
    }

    private boolean isDuplicateRequest(RequestEvent event) throws SQLException {
        String sql = """
            SELECT COUNT(*) FROM request_event 
            WHERE user_id = ?::uuid 
            AND event_type = 'REQUEST_APPROVED'
            AND payload->>'book_id' = ?
            AND created_at > NOW() - INTERVAL '7 days'
            """;

        try (PreparedStatement stmt = dbConnection.prepareStatement(sql)) {
            stmt.setString(1, event.getUserId());
            stmt.setString(2, event.getPayload().getBookId());
            
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                return rs.getInt(1) > 0;
            }
        }
        return false;
    }

    private boolean exceedsBudget(RequestEvent event) throws SQLException {
        // 本の価格を取得
        int bookPrice = getBookPrice(event.getPayload().getBookId());
        if (bookPrice == 0) {
            logger.warn("Book not found: {}", event.getPayload().getBookId());
            return true; // 本が見つからない場合は却下
        }

        // ユーザーの月予算を取得
        int monthlyBudget = getUserMonthlyBudget(event.getUserId());

        // 今月の承認済み合計額を取得
        int monthlySpent = getMonthlySpentAmount(event.getUserId());

        return (monthlySpent + bookPrice) > monthlyBudget;
    }

    private boolean isAgeAppropriate(RequestEvent event) throws SQLException {
        // ユーザーの年齢を取得
        int userAge = getUserAge(event.getUserId());
        if (userAge == -1) {
            return false; // ユーザー情報が見つからない場合は却下
        }

        // 本の対象年齢を取得
        String sql = "SELECT target_age_from, target_age_to FROM book WHERE id = ?::uuid";
        try (PreparedStatement stmt = dbConnection.prepareStatement(sql)) {
            stmt.setString(1, event.getPayload().getBookId());
            
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                int ageFrom = rs.getInt("target_age_from");
                int ageTo = rs.getInt("target_age_to");
                return userAge >= ageFrom && userAge <= ageTo;
            }
        }
        return false;
    }

    private boolean isReasonValid() {
        return random.nextBoolean(); // 50%の確率で承認
    }

    private int getBookPrice(String bookId) throws SQLException {
        String sql = "SELECT price FROM book WHERE id = ?::uuid";
        try (PreparedStatement stmt = dbConnection.prepareStatement(sql)) {
            stmt.setString(1, bookId);
            
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                return rs.getInt("price");
            }
        }
        return 0;
    }

    private int getUserMonthlyBudget(String userId) throws SQLException {
        String sql = "SELECT monthly_budget FROM \"user\" WHERE id = ?::uuid";
        try (PreparedStatement stmt = dbConnection.prepareStatement(sql)) {
            stmt.setString(1, userId);
            
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                return rs.getInt("monthly_budget");
            }
        }
        return 0;
    }

    private int getMonthlySpentAmount(String userId) throws SQLException {
        String sql = """
            SELECT COALESCE(SUM((payload->>'price')::int), 0) as total
            FROM request_event re
            JOIN book b ON b.id = (re.payload->>'book_id')::uuid
            WHERE re.user_id = ?::uuid 
            AND re.event_type = 'REQUEST_APPROVED'
            AND EXTRACT(YEAR FROM re.created_at) = EXTRACT(YEAR FROM NOW())
            AND EXTRACT(MONTH FROM re.created_at) = EXTRACT(MONTH FROM NOW())
            """;

        try (PreparedStatement stmt = dbConnection.prepareStatement(sql)) {
            stmt.setString(1, userId);
            
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                return rs.getInt("total");
            }
        }
        return 0;
    }

    private int getUserAge(String userId) throws SQLException {
        String sql = "SELECT date_of_birth FROM \"user\" WHERE id = ?::uuid";
        try (PreparedStatement stmt = dbConnection.prepareStatement(sql)) {
            stmt.setString(1, userId);
            
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                Date birthDate = rs.getDate("date_of_birth");
                return (int) ChronoUnit.YEARS.between(
                    birthDate.toLocalDate(), 
                    LocalDate.now()
                );
            }
        }
        return -1;
    }

    private RequestEvent createApprovedEvent(RequestEvent originalEvent) {
        return new RequestEvent(
            UUID.randomUUID().toString(),
            originalEvent.getRequestId(),
            "REQUEST_APPROVED",
            new RequestPayload(),
            originalEvent.getUserId(),
            LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME) + "Z"
        );
    }

    private RequestEvent createRejectedEvent(RequestEvent originalEvent, 
                                           String reasonCode, String message) {
        return new RequestEvent(
            UUID.randomUUID().toString(),
            originalEvent.getRequestId(),
            "REQUEST_REJECTED",
            new RequestPayload(reasonCode, message),
            originalEvent.getUserId(),
            LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME) + "Z"
        );
    }
}