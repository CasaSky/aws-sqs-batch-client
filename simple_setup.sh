#!/bin/bash

set -e

echo "=========================================="
echo "AWS SQS Batch Client - Setup Script"
echo "=========================================="
echo ""

# Get inputs
read -p "Enter your GitHub username: " GITHUB_USERNAME
read -p "Enter your name (for LICENSE and pom.xml): " AUTHOR_NAME
read -p "Enter your email: " AUTHOR_EMAIL
read -p "Enter initial commit message [Initial commit]: " COMMIT_MSG
COMMIT_MSG=${COMMIT_MSG:-"Initial commit"}

REPO_NAME="aws-sqs-batch-client"
GROUP_ID="io.github.$GITHUB_USERNAME"
PACKAGE_PATH=$(echo $GROUP_ID | tr '.' '/')

echo ""
echo "Configuration:"
echo "  GitHub: $GITHUB_USERNAME"
echo "  Repository: $REPO_NAME"
echo "  Group ID: $GROUP_ID"
echo "  Author: $AUTHOR_NAME <$AUTHOR_EMAIL>"
echo ""

read -p "Continue? (y/n): " CONFIRM
[[ ! $CONFIRM =~ ^[Yy]$ ]] && exit 0

# Create directory structure
echo "Creating project structure..."
mkdir -p src/main/java/$PACKAGE_PATH/sqsbatch
mkdir -p src/test/java/$PACKAGE_PATH/sqsbatch

# Function to extract class from combined file
extract_class() {
    local input_file=$1
    local class_name=$2
    local output_dir=$3
    
    awk -v class="$class_name" '
        /^\/\/ =+$/ { in_section=0 }
        $0 ~ "// [0-9]+\\. " class "\\.java" { in_section=1; next }
        in_section && /^package / { print; next }
        in_section && /^import / { print; next }
        in_section && /^$/ && !printed_package { next }
        in_section && !/^\/\// { print }
    ' "$input_file" > "$output_dir/${class_name}.java"
}

# Check if we have combined source file
if [ -f "all_classes.java" ]; then
    echo "Extracting classes from combined file..."
    extract_class "all_classes.java" "FifoMessage" "src/main/java/$PACKAGE_PATH/sqsbatch"
    extract_class "all_classes.java" "BatchProcessingException" "src/main/java/$PACKAGE_PATH/sqsbatch"
    extract_class "all_classes.java" "SqsBatcher" "src/main/java/$PACKAGE_PATH/sqsbatch"
    extract_class "all_classes.java" "AbstractQueueBatcher" "src/main/java/$PACKAGE_PATH/sqsbatch"
    extract_class "all_classes.java" "StandardQueueBatcher" "src/main/java/$PACKAGE_PATH/sqsbatch"
    extract_class "all_classes.java" "FifoQueueBatcher" "src/main/java/$PACKAGE_PATH/sqsbatch"
else
    # Move individual Java files if they exist
    echo "Moving individual source files..."
    [ -f "FifoMessage.java" ] && mv FifoMessage.java src/main/java/$PACKAGE_PATH/sqsbatch/
    [ -f "BatchProcessingException.java" ] && mv BatchProcessingException.java src/main/java/$PACKAGE_PATH/sqsbatch/
    [ -f "SqsBatcher.java" ] && mv SqsBatcher.java src/main/java/$PACKAGE_PATH/sqsbatch/
    [ -f "AbstractQueueBatcher.java" ] && mv AbstractQueueBatcher.java src/main/java/$PACKAGE_PATH/sqsbatch/
    [ -f "StandardQueueBatcher.java" ] && mv StandardQueueBatcher.java src/main/java/$PACKAGE_PATH/sqsbatch/
    [ -f "FifoQueueBatcher.java" ] && mv FifoQueueBatcher.java src/main/java/$PACKAGE_PATH/sqsbatch/
fi

# Move test files
echo "Moving test files..."
[ -f "StandardQueueBatcherTest.java" ] && mv StandardQueueBatcherTest.java src/test/java/$PACKAGE_PATH/sqsbatch/
[ -f "FifoQueueBatcherTest.java" ] && mv FifoQueueBatcherTest.java src/test/java/$PACKAGE_PATH/sqsbatch/

# Update package declarations in all Java files
echo "Updating package declarations..."
find src -name "*.java" -type f -exec sed -i.bak "s/package io.github.sqsbatch;/package $GROUP_ID.sqsbatch;/g" {} \;
find src -name "*.java" -type f -exec sed -i.bak "s/import io.github.sqsbatch/import $GROUP_ID.sqsbatch/g" {} \;
find src -name "*.bak" -delete

# Update pom.xml
echo "Updating pom.xml..."
sed -i.bak "s/io.github.placeholder/$GROUP_ID/g" pom.xml
sed -i.bak "s/placeholder/$GITHUB_USERNAME/g" pom.xml
sed -i.bak "s/Your Name/$AUTHOR_NAME/g" pom.xml
sed -i.bak "s/your.email@example.com/$AUTHOR_EMAIL/g" pom.xml
rm pom.xml.bak

# Update LICENSE
echo "Updating LICENSE..."
sed -i.bak "s/\[Your Name\]/$AUTHOR_NAME/" LICENSE
rm LICENSE.bak

# Update README
echo "Updating README..."
sed -i.bak "s/io.github.placeholder/$GROUP_ID/g" README.md
sed -i.bak "s/placeholder/$GITHUB_USERNAME/g" README.md
sed -i.bak "s/\[Your Name\]/$AUTHOR_NAME/g" README.md
sed -i.bak "s/your.email@example.com/$AUTHOR_EMAIL/g" README.md
rm README.md.bak

# Initialize git
echo "Initializing git..."
git init
git add .
git commit -m "$COMMIT_MSG"

# Create GitHub repo and push
echo "Creating GitHub repository..."
if command -v gh &> /dev/null; then
    gh auth status &> /dev/null || gh auth login
    gh repo create "$REPO_NAME" --public --source=. --remote=origin --push
    echo "✓ Repository created and pushed!"
else
    echo ""
    echo "GitHub CLI not found. Manual steps:"
    echo "1. Create repo at: https://github.com/new"
    echo "2. Run: git remote add origin https://github.com/$GITHUB_USERNAME/$REPO_NAME.git"
    echo "3. Run: git branch -M main"
    echo "4. Run: git push -u origin main"
fi

# Build
echo ""
echo "Building project..."
mvn clean install

echo ""
echo "=========================================="
echo "✓ Setup complete!"
echo "=========================================="
echo "Repository: https://github.com/$GITHUB_USERNAME/$REPO_NAME"