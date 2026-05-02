package com.vitalforge.notification.repository;

import com.vitalforge.notification.model.DeviceToken;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface DeviceTokenRepository extends JpaRepository<DeviceToken, Long> {
    Optional<DeviceToken> findByUserId(Long userId);
    Optional<DeviceToken> findByFcmToken(String fcmToken);
    boolean existsByFcmToken(String fcmToken);
    void deleteByUserId(Long userId);
}
