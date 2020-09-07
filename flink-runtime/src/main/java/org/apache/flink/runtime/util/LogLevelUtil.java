package org.apache.flink.runtime.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.impl.StaticLoggerBinder;

import com.kuaishou.infra.logger.KLoggerAdapter;

/**
 * Used for changing log level.
 */
public class LogLevelUtil {

	private static final Logger LOG = LoggerFactory.getLogger(LogLevelUtil.class);

	private static LogFrameworkType logFrameworkType;
	private static Object rootLogger = null;

	public static void init() {
		try {
			String type = StaticLoggerBinder.getSingleton().getLoggerFactoryClassStr();

			if (LogConstant.LOG4J_LOGGER_FACTORY.equals(type)) {
				logFrameworkType = LogFrameworkType.LOG4J;
				rootLogger = org.apache.log4j.LogManager.getRootLogger();
			} else if (LogConstant.LOGBACK_LOGGER_FACTORY.equals(type)) {
				logFrameworkType = LogFrameworkType.LOGBACK;
				rootLogger = LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
			} else if (LogConstant.KUAISHOU_LOGGER_FACTORY.equals(type)) {
				logFrameworkType = LogFrameworkType.KLOGGER;
				rootLogger = LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
			} else {
				logFrameworkType = LogFrameworkType.UNKNOWN;
				LOG.warn("Unknown log framework: type={}", type);
			}

			LOG.info("Use {} as logger impl {}", logFrameworkType, type);
		} catch (Throwable t) {
			LOG.warn("LogLevelUtil init failed.", t);
		}
	}

	public static void setLogLevel(String level) {
		if (rootLogger == null) {
			LOG.warn("rootLogger is null.");
			throw new RuntimeException("rootLogger is null.");
		}

		switch (logFrameworkType) {
			case LOG4J: {
				org.apache.log4j.Logger targetLogger = (org.apache.log4j.Logger) rootLogger;
				org.apache.log4j.Level targetLevel = org.apache.log4j.Level.toLevel(level);
				targetLogger.setLevel(targetLevel);
				break;
			}
			case LOGBACK: {
				ch.qos.logback.classic.Logger targetLogger = (ch.qos.logback.classic.Logger) rootLogger;
				ch.qos.logback.classic.Level targetLevel = ch.qos.logback.classic.Level.toLevel(level);
				targetLogger.setLevel(targetLevel);
				break;
			}
			case KLOGGER: {
				KLoggerAdapter targetLogger = (KLoggerAdapter) rootLogger;
				ch.qos.logback.classic.Level targetLevel = ch.qos.logback.classic.Level.toLevel(level);
				targetLogger.setLevel(targetLevel);
				break;
			}
			default: {
				LOG.warn("Unknown logger type.");
				throw new RuntimeException("Unknown logger type.");
			}
		}

		LOG.info("Set root logger level to {} success", level);
	}

	private class LogConstant {
		public static final String LOGBACK_LOGGER_FACTORY = "ch.qos.logback.classic.util.ContextSelectorStaticBinder";
		public static final String LOG4J_LOGGER_FACTORY = "org.slf4j.impl.Log4jLoggerFactory";
		public static final String KUAISHOU_LOGGER_FACTORY = "com.kuaishou.infra.logger.KLoggerFactory";
	}

	private enum LogFrameworkType {
		LOG4J,
		LOGBACK,
		KLOGGER,
		UNKNOWN
	}
}
