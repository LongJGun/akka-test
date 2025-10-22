package com.example.akkatest.repository;

import com.example.akkatest.domain.Job;
import com.mysql.cj.jdbc.MysqlDataSource;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

public class MySqlTaskRepository implements TaskRepository {
    private final DataSource dataSource;

    public MySqlTaskRepository(String url, String user, String password) {
        MysqlDataSource mysqlDataSource = new MysqlDataSource();
        mysqlDataSource.setURL(url);
        mysqlDataSource.setUser(user);
        mysqlDataSource.setPassword(password);
        this.dataSource = mysqlDataSource;
    }

    private Connection getConnection() throws SQLException {
        return dataSource.getConnection();
    }

    @Override
    public List<Job> fetchPendingJobs() {
        String sql = "SELECT id, payload FROM jobs WHERE status = 'PENDING' ORDER BY created_at ASC LIMIT 10";
        List<Job> jobs = new ArrayList<>();
        try (Connection connection = getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                jobs.add(new Job(resultSet.getString("id"), resultSet.getString("payload")));
            }
        } catch (SQLException exception) {
            throw new RepositoryException("Failed to fetch pending jobs", exception);
        }
        return jobs;
    }

    @Override
    public void markJobAsRunning(Job job) {
        updateStatus(job, "RUNNING");
    }

    @Override
    public void markJobAsCompleted(Job job) {
        updateStatus(job, "COMPLETED");
    }

    private void updateStatus(Job job, String status) {
        String sql = "UPDATE jobs SET status = ? WHERE id = ?";
        try (Connection connection = getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, status);
            statement.setString(2, job.getId());
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new RepositoryException("Failed to update job status to " + status, exception);
        }
    }
}
